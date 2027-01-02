//! The single-run HTML report against `hpc-compose stats`: the page's own
//! run integration (self-check badge, statistics of a selected window) must
//! give the numbers the CLI gives, and a live report must be reproducible.
//!
//! The page script is taken out of a rendered report and run in Node.js, so
//! these tests need `node` on `PATH`. Without it they fail, unless
//! `HPC_COMPOSE_SKIP_NODE_TESTS=1` asks for them to be skipped (see
//! `support::run_node_script`).

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::support::*;

/// Unix time of the first sampler tick (2025-12-07T09:33:20Z).
const T0: u64 = 1_765_100_000;

/// Two nodes with two GPUs each: `(node, GPU UUID)`.
const FLEET: [(&str, &str); 4] = [
    ("node-a", "GPU-A0"),
    ("node-a", "GPU-A1"),
    ("node-b", "GPU-B0"),
    ("node-b", "GPU-B1"),
];

fn iso(step: u64) -> String {
    let total = 20 + step;
    format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
}

/// Utilization of GPU `index` at `step`: varied, and at or below the idle
/// threshold now and then.
fn util_text(step: u64, index: usize) -> String {
    ((step * 7 + index as u64 * 13) % 100).to_string()
}

/// Board power of GPU `index` at `step`, in half watts so every sum is exact.
fn power_text(step: u64, index: usize) -> String {
    format!(
        "{:.1}",
        60.0 + ((step * 3 + index as u64 * 17) % 400) as f64 * 0.5
    )
}

/// The telemetry files of one synthetic run.
#[derive(Default)]
struct RunTelemetry {
    gpu: String,
    coverage: String,
    last_step: u64,
}

impl RunTelemetry {
    /// One row of a physical GPU as the sampler writes it.
    fn sample(&mut self, step: u64, node: &str, uuid: &str, util: Value, power: Value) {
        let row = json!({
            "sampled_at": iso(step), "node": node, "index": "0", "uuid": uuid,
            "utilization_gpu": util, "memory_used_mib": "4096", "memory_total_mib": "81920",
            "power_draw_w": power, "power_limit_w": "400.0"
        });
        self.gpu.push_str(&format!("{row}\n"));
    }

    /// One row of a MIG slice of the physical GPU `parent`.
    fn mig_slice(&mut self, step: u64, node: &str, uuid: &str, parent: &str, util: Value) {
        let row = json!({
            "sampled_at": iso(step), "node": node, "uuid": uuid, "device_kind": "mig",
            "parent_uuid": parent, "utilization_gpu": util, "memory_used_mib": Value::Null,
            "power_draw_w": Value::Null
        });
        self.gpu.push_str(&format!("{row}\n"));
    }

    fn tick(&mut self, step: u64, collector: &str, scope: &str, expected: u32, observed: u32) {
        let row = json!({
            "sampled_at": iso(step), "ts": T0 + step, "collector": collector, "scope": scope,
            "expected_nodes": expected, "observed_nodes": observed,
            "degraded": observed < expected
        });
        self.coverage.push_str(&format!("{row}\n"));
        self.last_step = self.last_step.max(step);
    }

    /// Ticks at `steps` for the whole fleet. Nothing reports during a full
    /// `outage`; only `node-a` reports where `node_b_missing`.
    fn fleet_ticks(
        mut self,
        steps: impl IntoIterator<Item = u64>,
        outage: impl Fn(u64) -> bool,
        node_b_missing: impl Fn(u64) -> bool,
    ) -> Self {
        for step in steps {
            if outage(step) {
                self.tick(step, "gpu", "unknown", 2, 0);
                continue;
            }
            let missing = node_b_missing(step);
            self.tick(step, "gpu", "allocation", 2, if missing { 1 } else { 2 });
            for (index, (node, uuid)) in FLEET.iter().enumerate() {
                if missing && *node == "node-b" {
                    continue;
                }
                self.sample(
                    step,
                    node,
                    uuid,
                    json!(util_text(step, index)),
                    json!(power_text(step, index)),
                );
            }
        }
        self
    }
}

fn every_five_seconds() -> impl Iterator<Item = u64> {
    (0..=60).step_by(5)
}

/// Writes `telemetry` as tracked job `job_id` of the project at `proj`, with
/// the sampler interval recorded in `meta.json` when given.
fn write_tracked_job(
    proj: &Path,
    compose: &Path,
    job_id: &str,
    telemetry: &RunTelemetry,
    sampler_interval: Option<u64>,
) {
    let sampler_meta = sampler_interval.map(|interval| {
        if telemetry.coverage.is_empty() {
            return json!({
                "interval_seconds": interval,
                "collectors": [{"name": "gpu", "enabled": true, "available": true}]
            });
        }
        let coverage = json!({
            "scope": "allocation", "expected_nodes": 2, "observed_nodes": 2,
            "degraded": false, "notes": []
        });
        json!({
            "interval_seconds": interval,
            "collectors": [
                { "name": "gpu", "enabled": true, "available": true, "coverage": coverage }
            ]
        })
    });
    write_tracked_job_files(
        proj,
        compose,
        &TrackedJobFiles {
            job_id,
            started_at: T0,
            finished_at: T0 + telemetry.last_step,
            completed: true,
            config_snapshot_yaml: "name: parity\nservices:\n  app:\n    image: busybox\n",
            gpu_jsonl: &telemetry.gpu,
            coverage_jsonl: &telemetry.coverage,
            sampler_meta,
            host: None,
        },
    );
}

fn stats_summary(proj: &Path, job_id: &str, window: Option<(u64, u64)>) -> Value {
    let window_text = window.map(|(from, to)| format!("{from}..{to}"));
    let mut args = vec![
        "--offline",
        "stats",
        "--archive-root",
        proj.to_str().unwrap(),
        "--job-id",
        job_id,
        "--summary",
        "--format",
        "json",
    ];
    if let Some(text) = window_text.as_deref() {
        args.extend(["--window", text]);
    }
    let out = run_cli(proj, &args);
    assert_success(&out);
    let parsed: Value = serde_json::from_str(&stdout_text(&out)).expect("stats json");
    parsed["summary"].clone()
}

fn render_report(proj: &Path, job_id: &str) -> (PathBuf, String) {
    let path = proj.join(format!("report-{job_id}.html"));
    let out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            job_id,
            "--html",
            path.to_str().unwrap(),
        ],
    );
    assert_success(&out);
    let html = fs::read_to_string(&path).expect("report html");
    (path, html)
}

/// Every value the page integrates, as `(JSON pointer, value)`; integers and
/// floats of the same value compare equal.
fn integrated_values(summary: &Value) -> Vec<(&'static str, Option<f64>)> {
    [
        "/gpu_energy_joules",
        "/gpu_energy_wh",
        "/gpu_power_mean_w",
        "/idle_gpu_seconds",
        "/gpu_util_pct/min",
        "/gpu_util_pct/mean",
        "/gpu_util_pct/p95",
        "/gpu_util_pct/max",
        "/gpu_util_pct/sample_count",
        "/observed_seconds",
        "/uncovered_seconds",
        "/coverage_ratio",
    ]
    .into_iter()
    .map(|pointer| (pointer, summary.pointer(pointer).and_then(Value::as_f64)))
    .collect()
}

struct ParityCase {
    name: &'static str,
    job_id: &'static str,
    telemetry: RunTelemetry,
    sampler_interval: Option<u64>,
    /// Seconds after the first tick of the window compared with
    /// `stats --window`.
    window: (u64, u64),
    /// Unobserved node-time of the whole run the job layer must report, so
    /// each case is known to contain the gap its name promises.
    uncovered_seconds: f64,
    /// Values computed by hand that `stats` and the page must both report,
    /// as `(JSON pointer into the summary, value)`: for the whole run, and
    /// for `window`. Empty where a case only compares the two integrators.
    expected_whole: &'static [(&'static str, f64)],
    expected_windowed: &'static [(&'static str, f64)],
}

/// One GPU sampled every 5 s that is silent between +10 s and +610 s; every
/// tick that exists is complete. Idle (2 %) before the stall, busy after it.
fn one_gpu_ten_minute_stall() -> RunTelemetry {
    let mut telemetry = RunTelemetry::default();
    for (step, util, power) in [
        (0, "2", "100.0"),
        (5, "2", "120.0"),
        (10, "2", "200.0"),
        (610, "90", "400.0"),
        (615, "90", "300.0"),
        (620, "90", "300.0"),
    ] {
        telemetry.tick(step, "gpu", "allocation", 1, 1);
        telemetry.sample(step, "node-a", "GPU-A0", json!(util), json!(power));
    }
    telemetry
}

/// Two nodes with one GPU each and complete ticks every 5 s for a minute:
/// `node-a` reports at every tick, `node-b` nothing between +10 s and +50 s.
fn one_of_two_nodes_stalls() -> RunTelemetry {
    let mut telemetry = RunTelemetry::default();
    for step in every_five_seconds() {
        telemetry.tick(step, "gpu", "allocation", 2, 2);
        telemetry.sample(step, "node-a", "GPU-A0", json!("50"), json!("100.0"));
    }
    for (step, util, power) in [
        (0, "3", "200.0"),
        (5, "3", "200.0"),
        (10, "3", "240.0"),
        (50, "80", "400.0"),
        (55, "80", "400.0"),
        (60, "80", "400.0"),
    ] {
        telemetry.sample(step, "node-b", "GPU-B0", json!(util), json!(power));
    }
    telemetry
}

fn parity_cases() -> Vec<ParityCase> {
    let fleet = RunTelemetry::default;
    let never = |_: u64| false;

    // A physical GPU whose MIG slices carry no metrics (as the sampler writes
    // them), and one whose slices report utilization and so stand in for it.
    let mut mig = RunTelemetry::default();
    for step in every_five_seconds() {
        mig.tick(step, "gpu", "allocation", 1, 1);
        mig.sample(
            step,
            "node-a",
            "GPU-P",
            json!(util_text(step, 0)),
            json!("200.0"),
        );
        mig.mig_slice(step, "node-a", "MIG-P1", "GPU-P", Value::Null);
        mig.mig_slice(step, "node-a", "MIG-P2", "GPU-P", Value::Null);
        mig.sample(step, "node-a", "GPU-Q", json!("90"), json!("150.5"));
        mig.mig_slice(
            step,
            "node-a",
            "MIG-Q1",
            "GPU-Q",
            json!(if step < 30 { "3" } else { "40" }),
        );
        mig.mig_slice(step, "node-a", "MIG-Q2", "GPU-Q", json!(util_text(step, 3)));
    }

    // Readings the integrator must drop: negative, not a number, absent.
    let mut odd_power = RunTelemetry::default();
    for step in every_five_seconds() {
        odd_power.tick(step, "gpu", "allocation", 1, 1);
        let power = match step {
            10 => json!("-5.0"),
            20 | 25 => json!("[N/A]"),
            40 => Value::Null,
            _ => json!(power_text(step, 0)),
        };
        let util = if step == 30 {
            json!("N/A")
        } else {
            json!(util_text(step, 0))
        };
        odd_power.sample(step, "node-a", "GPU-A0", util, power);
        odd_power.sample(step, "node-a", "GPU-A1", json!(" 4 "), json!(" 99.5 "));
    }

    // The collector says nothing was observed from +25 s to +40 s, yet one
    // GPU has rows on both edges of that outage and one inside it.
    let mut boundary = RunTelemetry::default();
    for step in every_five_seconds() {
        let outage = (25..40).contains(&step);
        if outage {
            boundary.tick(step, "gpu", "unknown", 1, 0);
        } else {
            boundary.tick(step, "gpu", "allocation", 1, 1);
        }
        if !outage || step == 25 || step == 30 {
            boundary.sample(
                step,
                "node-a",
                "GPU-A0",
                json!("2"),
                json!(power_text(step, 0)),
            );
        }
        if !outage {
            boundary.sample(
                step,
                "node-a",
                "GPU-A1",
                json!("50"),
                json!(power_text(step, 1)),
            );
        }
    }

    // A CPU-only node: the GPU collector never observed anything, so the CPU
    // collector decides the observed time.
    let mut cpu_only = RunTelemetry::default();
    for step in every_five_seconds() {
        cpu_only.tick(step, "gpu", "allocation", 1, 0);
        let scope = if step == 30 { "unknown" } else { "allocation" };
        cpu_only.tick(step, "cpu", scope, 1, u32::from(step != 30));
    }

    let stalled = || {
        fleet().fleet_ticks(
            (0..=20).step_by(5).chain((620..=640).step_by(5)),
            never,
            never,
        )
    };
    let mut one_node = fleet().fleet_ticks(every_five_seconds(), never, |s| (20..=30).contains(&s));
    let mut legacy = fleet().fleet_ticks(every_five_seconds(), never, never);
    legacy.coverage.clear();
    for step in every_five_seconds() {
        one_node.tick(step, "cpu", "allocation", 2, 2);
    }

    let case = |name, job_id, telemetry, uncovered_seconds| ParityCase {
        name,
        job_id,
        telemetry,
        sampler_interval: Some(5),
        window: (10, 45),
        uncovered_seconds,
        expected_whole: &[],
        expected_windowed: &[],
    };
    vec![
        case(
            "no gaps",
            "88001",
            fleet().fleet_ticks(every_five_seconds(), never, never),
            0.0,
        ),
        case(
            "full outage",
            "88002",
            fleet().fleet_ticks(every_five_seconds(), |s| (25..=40).contains(&s), never),
            20.0,
        ),
        case("one of two nodes missing", "88003", one_node, 7.5),
        case(
            "gap at run start",
            "88004",
            fleet().fleet_ticks(every_five_seconds(), |s| s <= 10, never),
            15.0,
        ),
        case(
            "gap at run end",
            "88005",
            fleet().fleet_ticks(every_five_seconds(), |s| s >= 50, never),
            10.0,
        ),
        case(
            "two adjacent gaps",
            "88006",
            fleet().fleet_ticks(
                every_five_seconds(),
                |s| s == 15 || s == 20,
                |s| s == 25 || s == 30,
            ),
            15.0,
        ),
        case("sample exactly on a gap boundary", "88007", boundary, 15.0),
        case("MIG slices with a parent row", "88008", mig, 0.0),
        case("negative or missing power", "88009", odd_power, 0.0),
        ParityCase {
            window: (10, 625),
            ..case("ten-minute sampler stall", "88010", stalled(), 595.0)
        },
        ParityCase {
            sampler_interval: None,
            window: (10, 625),
            ..case(
                "stall without a recorded sampler interval",
                "88011",
                stalled(),
                0.0,
            )
        },
        case(
            "GPU collector never observed a node",
            "88012",
            cpu_only,
            5.0,
        ),
        // The stalled pair [+10 s, +610 s] counts for one sampler interval
        // at the sample before it. Whole run, pair by pair:
        //   [0, 5]      0.5 * (100 + 120) * 5 =  550 J
        //   [5, 10]     0.5 * (120 + 200) * 5 =  800 J
        //   [10, 610]   stalled: 200 W * 5 s  = 1000 J
        //   [610, 615]  0.5 * (400 + 300) * 5 = 1750 J
        //   [615, 620]  0.5 * (300 + 300) * 5 = 1500 J
        // 5600 J = 1.5556 Wh over 25 device-seconds (224 W); idle 5 + 5 + 5 s;
        // GPU util weighted over the five 5 s credited stretches:
        // (2*15 + 90*10) / 25 = 37.2%, p95 = 90.0%.
        // five ticks observed 5 s each of the 620 s.
        // Window +5 s..+615 s (clipped wall = 610 s): 800 + 1000 + 1750 = 3550 J
        // = 0.9861 Wh over 15 device-seconds (236.67 W); idle 5 + 5 s;
        // GPU util weighted over [5,10], [10,15], [610,615]:
        // (2*10 + 90*5) / 15 = 31.33%, p95 = 90.0%;
        // three ticks observed 15 s, and the other 595 s of the 610 s window
        // were not observed.
        ParityCase {
            window: (5, 615),
            expected_whole: &[
                ("/gpu_energy_joules", 5600.0),
                ("/gpu_energy_wh", 1.5556),
                ("/gpu_power_mean_w", 224.0),
                ("/idle_gpu_seconds", 15.0),
                ("/gpu_util_pct/mean", 37.2),
                ("/gpu_util_pct/p95", 90.0),
                ("/observed_seconds", 25.0),
                ("/uncovered_seconds", 595.0),
                ("/coverage_ratio", 25.0 / 620.0),
            ],
            expected_windowed: &[
                ("/gpu_energy_joules", 3550.0),
                ("/gpu_energy_wh", 0.9861),
                ("/gpu_power_mean_w", 236.67),
                ("/idle_gpu_seconds", 10.0),
                ("/gpu_util_pct/mean", 31.33),
                ("/gpu_util_pct/p95", 90.0),
                ("/observed_seconds", 15.0),
                ("/uncovered_seconds", 595.0),
                ("/coverage_ratio", 15.0 / 610.0),
            ],
            ..case(
                "stall counted as one interval, computed by hand",
                "88013",
                one_gpu_ten_minute_stall(),
                595.0,
            )
        },
        // The same samples without a recorded sampler interval: the pair is
        // bridged, 0.5 * (200 + 400) * 600 = 180 000 J and 600 idle seconds
        // instead of 1000 J and 5 s. Whole run: 550 + 800 + 180 000 + 1750 +
        // 1500 = 184 600 J = 51.2778 Wh over 620 device-seconds (297.74 W);
        // idle 5 + 5 + 600 s. Window +5 s..+615 s (clipped wall = 610 s):
        // 800 + 180 000 + 1750 = 182 550 J = 50.7083 Wh over 610 device-seconds
        // (299.26 W); idle 5 + 600 s; 610 s observed of the 610 s window (1.0).
        ParityCase {
            sampler_interval: None,
            window: (5, 615),
            expected_whole: &[
                ("/gpu_energy_joules", 184_600.0),
                ("/gpu_energy_wh", 51.2778),
                ("/gpu_power_mean_w", 297.74),
                ("/idle_gpu_seconds", 610.0),
                ("/observed_seconds", 620.0),
                ("/uncovered_seconds", 0.0),
                ("/coverage_ratio", 1.0),
            ],
            expected_windowed: &[
                ("/gpu_energy_joules", 182_550.0),
                ("/gpu_energy_wh", 50.7083),
                ("/gpu_power_mean_w", 299.26),
                ("/idle_gpu_seconds", 605.0),
                ("/observed_seconds", 610.0),
                ("/uncovered_seconds", 0.0),
                ("/coverage_ratio", 1.0),
            ],
            ..case(
                "the same stall bridged without a sampler interval, computed by hand",
                "88014",
                one_gpu_ten_minute_stall(),
                0.0,
            )
        },
        // `node-a`: 100 W over twelve 5 s pairs = 6000 J, never idle.
        // `node-b`: [0, 5] 1000 J, [5, 10] 0.5 * (200 + 240) * 5 = 1100 J,
        // [10, 50] stalled: 240 W * 5 s = 1200 J (bridged it would be
        // 0.5 * (240 + 400) * 40 = 12 800 J), [50, 55] and [55, 60] 2000 J
        // each = 7300 J; idle 5 + 5 + 5 s.
        // Whole run: 13 300 J = 3.6944 Wh over 60 + 25 device-seconds
        // (156.47 W); every tick was complete.
        // Window +5 s..+55 s (clipped wall = 50 s): 5000 + 1100 + 1200 + 2000 =
        // 9300 J = 2.5833 Wh over 50 + 15 device-seconds (143.08 W); idle
        // 5 + 5 s; 50 s observed of the 50 s window (1.0).
        ParityCase {
            window: (5, 55),
            expected_whole: &[
                ("/gpu_energy_joules", 13_300.0),
                ("/gpu_energy_wh", 3.6944),
                ("/gpu_power_mean_w", 156.47),
                ("/idle_gpu_seconds", 15.0),
                ("/observed_seconds", 60.0),
                ("/uncovered_seconds", 0.0),
                ("/coverage_ratio", 1.0),
            ],
            expected_windowed: &[
                ("/gpu_energy_joules", 9300.0),
                ("/gpu_energy_wh", 2.5833),
                ("/gpu_power_mean_w", 143.08),
                ("/idle_gpu_seconds", 10.0),
                ("/observed_seconds", 50.0),
                ("/uncovered_seconds", 0.0),
                ("/coverage_ratio", 1.0),
            ],
            ..case(
                "one of two nodes stalls under complete ticks, computed by hand",
                "88015",
                one_of_two_nodes_stalls(),
                0.0,
            )
        },
        // Non-tick-aligned window (+2 s..+12 s) straddling [0, 5], [5, 10],
        // [10, 15] intervals: verifies clipped intervals and linear endpoint
        // interpolation for GPU energy match between Rust and browser JS.
        ParityCase {
            window: (2, 12),
            ..case(
                "straddling non-tick-aligned window",
                "88016",
                fleet().fleet_ticks(every_five_seconds(), never, never),
                0.0,
            )
        },
        ParityCase {
            window: (2, 12),
            expected_whole: &[("/observed_seconds", 60.0), ("/coverage_ratio", 1.0)],
            expected_windowed: &[("/observed_seconds", 10.0), ("/coverage_ratio", 1.0)],
            ..case(
                "legacy sampler with neither coverage events nor a recorded coverage fraction",
                "88017",
                legacy,
                0.0,
            )
        },
    ]
}

#[test]
fn page_integrator_matches_stats_for_the_whole_run_and_for_a_window() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    for case in parity_cases() {
        let name = case.name;
        write_tracked_job(
            proj,
            &compose,
            case.job_id,
            &case.telemetry,
            case.sampler_interval,
        );
        let whole = stats_summary(proj, case.job_id, None);
        let window_unix = (T0 + case.window.0, T0 + case.window.1);
        let windowed = stats_summary(proj, case.job_id, Some(window_unix));
        assert_eq!(
            whole["uncovered_seconds"].as_f64(),
            Some(case.uncovered_seconds),
            "{name}: the case does not contain the gap it is named for"
        );
        // `stats --window` clips wall_seconds to the overlap of the job
        // execution span with `[w_start, w_end]`.
        assert_eq!(
            windowed["wall_seconds"].as_u64(),
            Some(case.window.1 - case.window.0),
            "{name}: wall_seconds clipped to window"
        );

        let (_, html) = render_report(proj, case.job_id);
        let payload: Value =
            serde_json::from_str(tag_body(&html, "hpc-report-data")).expect("payload");
        assert_eq!(
            payload["model"]["stats_output"]["summary"], whole,
            "{name}: the report embeds the summary `stats --summary` prints"
        );
        let script = format!(
            "const model = {model};\n\
             const input = globalThis.__hpcDecodeIntegratorInput(model);\n\
             const summary = model.stats_output.summary;\n\
             const options = window => ({{ idleThresholdPct: summary.idle_gpu_threshold_pct, \
             samplerIntervalSeconds: input.samplerIntervalSeconds, wallSeconds: summary.wall_seconds, \
             executionSpanRelS: input.executionSpanRelS, cpuSampleRelS: input.cpuSampleRelS, \
             legacyCoverageFraction: input.legacyCoverageFraction, names: input.names, \
             supportsAllocationConclusions: model.supports_allocation_conclusions !== false, \
             totalsEvidence: (model.totals_evidence || {{}}).gpu_energy, window }});\n\
             console.log(JSON.stringify({{\n\
               whole: globalThis.__hpcIntegrateRun(input.samples, input.events, options(null)),\n\
               windowed: globalThis.__hpcIntegrateRun(input.samples, input.events, options([{from}, {to}])),\n\
               check: globalThis.__hpcVerifySingleRun(model)\n\
             }}));",
            model = payload["model"],
            from = case.window.0,
            to = case.window.1,
        );
        let Some(js) = run_in_node(
            "report_single_run::page_integrator_matches_stats_for_the_whole_run_and_for_a_window",
            proj,
            &format!("parity-{}", case.job_id),
            tag_body(&html, "hpc-report-app"),
            &script,
        ) else {
            return;
        };

        assert_eq!(
            integrated_values(&js["whole"]),
            integrated_values(&whole),
            "{name}: whole run, page (left) against stats (right)"
        );
        assert_eq!(
            integrated_values(&js["windowed"]),
            integrated_values(&windowed),
            "{name}: window +{}s..+{}s, page (left) against stats --window (right)",
            case.window.0,
            case.window.1
        );
        assert_eq!(js["check"]["verified"], true, "{name}: {}", js["check"]);
        assert_eq!(js["check"]["skipped"], false, "{name}: {}", js["check"]);
        assert_eq!(js["check"]["diffs"], json!([]), "{name}");

        // Absolute values computed by hand: `stats` and the page agreeing
        // with each other is not enough when both could bridge a stall.
        for (scope, expected, rust, page) in [
            ("whole run", case.expected_whole, &whole, &js["whole"]),
            ("window", case.expected_windowed, &windowed, &js["windowed"]),
        ] {
            for (pointer, value) in expected {
                assert_eq!(
                    rust.pointer(pointer).and_then(Value::as_f64),
                    Some(*value),
                    "{name}: {scope} {pointer} of stats"
                );
                assert_eq!(
                    page.pointer(pointer).and_then(Value::as_f64),
                    Some(*value),
                    "{name}: {scope} {pointer} of the page"
                );
            }
        }
    }
}

#[test]
fn page_self_check_names_the_value_that_differs() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(
        every_five_seconds(),
        |s| (25..=40).contains(&s),
        |_| false,
    );
    write_tracked_job(proj, &compose, "88020", &telemetry, Some(5));
    let (_, html) = render_report(proj, "88020");
    let payload: Value = serde_json::from_str(tag_body(&html, "hpc-report-data")).expect("payload");
    let script = format!(
        "const model = {model};\n\
         const summary = model.stats_output.summary;\n\
         const tampered = (field, delta) => {{\n\
           const copy = JSON.parse(JSON.stringify(model));\n\
           copy.stats_output.summary[field] += delta;\n\
           return globalThis.__hpcVerifySingleRun(copy).diffs;\n\
         }};\n\
         console.log(JSON.stringify({{\n\
           energy: tampered('gpu_energy_wh', 0.001),\n\
           idle: tampered('idle_gpu_seconds', 5),\n\
           uptime: tampered('coverage_ratio', -0.05),\n\
           rounding: tampered('gpu_energy_wh', 0.00004),\n\
           energy_wh: summary.gpu_energy_wh\n\
         }}));",
        model = payload["model"],
    );
    let Some(js) = run_in_node(
        "report_single_run::page_self_check_names_the_value_that_differs",
        proj,
        "tamper",
        tag_body(&html, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    let first = |key: &str| js[key][0].as_str().unwrap_or_default().to_string();
    assert!(first("energy").starts_with("energy Wh: Rust="), "{js}");
    assert!(first("idle").starts_with("idle GPU s: Rust="), "{js}");
    // User-facing text says telemetry uptime, whatever the field is called.
    assert!(
        first("uptime").starts_with("telemetry uptime: Rust="),
        "{js}"
    );
    assert!(!js.to_string().contains("coverage"), "{js}");
    // Less than the last digit the summary rounds to is not a difference.
    assert_eq!(js["rounding"], json!([]), "{js}");
    assert!(js["energy_wh"].as_f64().unwrap() > 0.0);
}

#[test]
fn zoomed_time_spans_are_placed_and_clipped_against_the_visible_window() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(every_five_seconds(), |_| false, |_| false);
    write_tracked_job(proj, &compose, "88030", &telemetry, Some(5));
    let (_, html) = render_report(proj, "88030");
    let script = "const place = globalThis.__hpcSpanInWindow;\n\
         console.log(JSON.stringify({\n\
           whole_run: place(600, 900, 0, 3000),\n\
           inside_zoom: place(600, 900, 500, 1500),\n\
           cut_left: place(300, 900, 500, 1500),\n\
           cut_right: place(1200, 2400, 500, 1500),\n\
           covers_window: place(0, 3000, 500, 1500),\n\
           before_window: place(100, 400, 500, 1500),\n\
           ends_where_window_starts: place(100, 500, 500, 1500),\n\
           starts_where_window_ends: place(1500, 1800, 500, 1500),\n\
           marker_inside: place(750, 750, 500, 1500),\n\
           marker_on_left_edge: place(500, 500, 500, 1500),\n\
           marker_on_right_edge: place(1500, 1500, 500, 1500),\n\
           marker_outside: place(1501, 1501, 500, 1500),\n\
           empty_window: place(0, 10, 500, 500)\n\
         }));";
    let Some(js) = run_in_node(
        "report_single_run::zoomed_time_spans_are_placed_and_clipped_against_the_visible_window",
        proj,
        "zoom",
        tag_body(&html, "hpc-report-app"),
        script,
    ) else {
        return;
    };
    // (left %, width %, cut at the start, cut at the end) of a placed span.
    let assert_placed = |key: &str, left: f64, width: f64, cut_start: bool, cut_end: bool| {
        let span = &js[key];
        let close = |field: &str, expected: f64| {
            span[field]
                .as_f64()
                .is_some_and(|value| (value - expected).abs() < 1e-9)
        };
        assert!(
            close("left", left)
                && close("width", width)
                && span["cutStart"] == cut_start
                && span["cutEnd"] == cut_end,
            "{key}: {span}"
        );
    };
    assert_placed("whole_run", 20.0, 10.0, false, false);
    // The same span after zooming to +500 s..+1500 s: a boundary at +600 s
    // sits a tenth into the window, exactly where the chart axis puts it.
    assert_placed("inside_zoom", 10.0, 30.0, false, false);
    assert_placed("cut_left", 0.0, 40.0, true, false);
    assert_placed("cut_right", 70.0, 30.0, false, true);
    assert_placed("covers_window", 0.0, 100.0, true, true);
    for hidden in [
        "before_window",
        "ends_where_window_starts",
        "starts_where_window_ends",
        "marker_outside",
        "empty_window",
    ] {
        assert_eq!(js[hidden], Value::Null, "{hidden}");
    }
    assert_placed("marker_inside", 25.0, 0.0, false, false);
    assert_placed("marker_on_left_edge", 0.0, 0.0, false, false);
    assert_placed("marker_on_right_edge", 100.0, 0.0, false, false);
}

#[test]
fn live_report_renders_byte_identically_twice_and_names_no_staging_path() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(
        every_five_seconds(),
        |s| (25..=40).contains(&s),
        |_| false,
    );
    write_tracked_job(proj, &compose, "88040", &telemetry, Some(5));

    // Two processes, each staging its own throwaway export of the run.
    let mut pages = Vec::new();
    let mut figures = Vec::new();
    for name in ["first", "second"] {
        let html = proj.join(format!("{name}.html"));
        let svg = proj.join(format!("{name}.svg"));
        let out = run_cli(
            proj,
            &[
                "stats",
                "-f",
                compose.to_str().unwrap(),
                "--job-id",
                "88040",
                "--html",
                html.to_str().unwrap(),
                "--svg",
                svg.to_str().unwrap(),
            ],
        );
        assert_success(&out);
        pages.push(fs::read_to_string(html).expect("live html"));
        figures.push(fs::read_to_string(svg).expect("live svg"));
    }
    assert!(
        pages[0] == pages[1],
        "live HTML differs between two renders"
    );
    assert!(
        figures[0] == figures[1],
        "live SVG differs between two renders"
    );

    let page = &pages[0];
    assert!(
        !page.contains("hpc-compose-report-"),
        "staging directory name leaked"
    );
    let payload: Value = serde_json::from_str(tag_body(page, "hpc-report-data")).expect("payload");
    let model = &payload["model"];
    assert_eq!(model["archive_label"], "<archive-root>");
    assert_eq!(
        model["stats_output"]["record"]["compose_file"],
        "<archive-root>/compose.yaml"
    );
    let metrics_dir = model["stats_output"]["metrics_dir"]
        .as_str()
        .unwrap_or_default();
    assert!(metrics_dir.starts_with("<archive-root>/"), "{metrics_dir}");
    // The digest of an export nobody can open again is not offered.
    assert!(model.get("bundle_sha256sums_digest").is_none());
    // The live report still cross-checks itself.
    let Some(js) = run_in_node(
        "report_single_run::live_report_renders_byte_identically_twice_and_names_no_staging_path",
        proj,
        "live-check",
        tag_body(page, "hpc-report-app"),
        &format!("console.log(JSON.stringify(globalThis.__hpcVerifySingleRun({model})));"),
    ) else {
        return;
    };
    assert_eq!(js["verified"], true, "{js}");
    assert_eq!(js["skipped"], false, "{js}");
}

#[test]
fn archive_replay_renders_the_same_bytes_wherever_the_bundle_sits() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path().join("project");
    fs::create_dir_all(&proj).expect("project dir");
    let compose = write_compose(
        &proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(
        every_five_seconds(),
        |s| (25..=40).contains(&s),
        |_| false,
    );
    write_tracked_job(&proj, &compose, "88050", &telemetry, Some(5));
    let logs = proj.join(".hpc-compose/88050/logs");
    fs::create_dir_all(&logs).expect("logs dir");
    fs::write(logs.join("app.log"), "INFO start\nWARNING slow step\n").expect("app log");

    // One bundle, exported once, then unpacked in two unrelated places.
    let bundle = tmp.path().join("exported");
    let out = run_cli(
        &proj,
        &[
            "jobs",
            "export",
            "--offline",
            "--job-id",
            "88050",
            "--out",
            bundle.to_str().unwrap(),
            "--include-logs",
        ],
    );
    assert_success(&out);
    let places = [
        tmp.path().join("first-place/run-archive"),
        tmp.path().join("elsewhere/nested/copy-of-the-run"),
    ];
    let mut pages = Vec::new();
    let mut figures = Vec::new();
    for (index, place) in places.iter().enumerate() {
        copy_tree(&bundle, place);
        let html = tmp.path().join(format!("replay-{index}.html"));
        let svg = tmp.path().join(format!("replay-{index}.svg"));
        // Rendered from another working directory each time, too.
        let out = run_cli(
            place.parent().unwrap(),
            &[
                "--offline",
                "stats",
                "--archive-root",
                place.to_str().unwrap(),
                "--job-id",
                "88050",
                "--summary",
                "--by-phase",
                "--html",
                html.to_str().unwrap(),
                "--svg",
                svg.to_str().unwrap(),
            ],
        );
        assert_success(&out);
        pages.push(fs::read_to_string(html).expect("replay html"));
        figures.push(fs::read_to_string(svg).expect("replay svg"));
    }
    assert!(
        pages[0] == pages[1],
        "archive HTML differs between two places"
    );
    assert!(
        figures[0] == figures[1],
        "archive SVG differs between two places"
    );

    // Neither place is named, in whatever spelling: as typed, as resolved,
    // or by the name of its last directory.
    let page = &pages[0];
    let figure = &figures[0];
    for place in &places {
        let canonical = fs::canonicalize(place).expect("canonical place");
        for spelling in [
            place.to_str().unwrap(),
            canonical.to_str().unwrap(),
            place.file_name().unwrap().to_str().unwrap(),
            tmp.path().file_name().unwrap().to_str().unwrap(),
        ] {
            assert!(!page.contains(spelling), "HTML names {spelling}");
            assert!(!figure.contains(spelling), "SVG names {spelling}");
        }
    }

    let payload: Value = serde_json::from_str(tag_body(page, "hpc-report-data")).expect("payload");
    let model = &payload["model"];
    // An archive replay, not a live report, although both name the root by
    // the same placeholder.
    assert_eq!(model["live"], false);
    assert_eq!(model["archive_label"], "<archive-root>");
    let record = &model["stats_output"]["record"];
    assert_eq!(record["submit_dir"], "<archive-root>");
    assert_eq!(record["compose_file"], "<archive-root>/compose.yaml");
    for field in ["script_path", "cache_dir", "batch_log", "runtime_root"] {
        let path = record[field].as_str().unwrap_or_default();
        assert!(path.starts_with("<archive-root>/"), "{field}: {path}");
    }
    let app_log = record["service_logs"]["app"].as_str().unwrap_or_default();
    assert!(app_log.starts_with("<archive-root>/"), "{app_log}");
    let metrics_dir = model["stats_output"]["metrics_dir"]
        .as_str()
        .unwrap_or_default();
    assert!(metrics_dir.starts_with("<archive-root>/"), "{metrics_dir}");

    // The command the page carries reproduces it: it names the option, with
    // the placeholder instead of a directory.
    let command = payload["cli_command"].as_str().unwrap_or_default();
    assert!(
        command.starts_with("hpc-compose stats --archive-root '<archive-root>' --job-id 88050 "),
        "{command}"
    );
    assert!(
        figure.contains("--archive-root &#39;&lt;archive-root&gt;&#39;")
            || figure.contains("--archive-root '&lt;archive-root&gt;'"),
        "the figure states the same command"
    );
    let quick = model["files_inventory"]["quick_commands"]
        .as_array()
        .expect("quick commands");
    assert!(!quick.is_empty());
    for pair in quick {
        let quick_command = pair[1].as_str().unwrap_or_default();
        assert!(
            quick_command.contains(" --archive-root '<archive-root>' --job-id 88050"),
            "{quick_command}"
        );
    }

    // Relabelling touches the embedded copy only: the numbers are the ones
    // `stats --format json` gives for the archive, and that output still
    // names the real directory.
    let cli = run_cli(
        &places[0],
        &[
            "--offline",
            "stats",
            "--archive-root",
            places[0].to_str().unwrap(),
            "--job-id",
            "88050",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&cli);
    let cli_json: Value = serde_json::from_str(&stdout_text(&cli)).expect("stats json");
    assert_eq!(model["stats_output"]["summary"], cli_json["summary"]);
    assert_eq!(model["stats_output"]["phases"], cli_json["phases"]);
    let cli_compose = cli_json["record"]["compose_file"]
        .as_str()
        .unwrap_or_default();
    assert!(
        cli_compose.ends_with("/first-place/run-archive/compose.yaml"),
        "{cli_compose}"
    );
    // The page still cross-checks itself.
    let Some(js) = run_in_node(
        "report_single_run::archive_replay_renders_the_same_bytes_wherever_the_bundle_sits",
        tmp.path(),
        "replay-check",
        tag_body(page, "hpc-report-app"),
        &format!("console.log(JSON.stringify(globalThis.__hpcVerifySingleRun({model})));"),
    ) else {
        return;
    };
    assert_eq!(js["verified"], true, "{js}");
}

/// An archive given by a relative directory is named as it was typed, so the
/// commands of the report run word for word from the directory it was
/// rendered in, and the page still names no path of the rendering machine.
#[test]
fn archive_replay_from_a_relative_directory_gives_commands_that_run_as_copied() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path().join("project");
    fs::create_dir_all(&proj).expect("project dir");
    let compose = write_compose(
        &proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(every_five_seconds(), |_| false, |_| false);
    write_tracked_job(&proj, &compose, "88055", &telemetry, Some(5));
    let logs = proj.join(".hpc-compose/88055/logs");
    fs::create_dir_all(&logs).expect("logs dir");
    fs::write(logs.join("app.log"), "INFO start\nWARNING slow step\n").expect("app log");

    let work = tmp.path().join("work");
    fs::create_dir_all(&work).expect("work dir");
    let out = run_cli(
        &proj,
        &[
            "jobs",
            "export",
            "--offline",
            "--job-id",
            "88055",
            "--out",
            work.join("run-archive").to_str().unwrap(),
            "--include-logs",
        ],
    );
    assert_success(&out);
    let html = work.join("replay.html");
    let out = run_cli(
        &work,
        &[
            "--offline",
            "stats",
            "--archive-root",
            "run-archive",
            "--job-id",
            "88055",
            "--summary",
            "--by-phase",
            "--html",
            html.to_str().unwrap(),
        ],
    );
    assert_success(&out);
    let page = fs::read_to_string(&html).expect("replay html");
    let canonical = fs::canonicalize(tmp.path()).expect("canonical tmpdir");
    for spelling in [tmp.path().to_str().unwrap(), canonical.to_str().unwrap()] {
        assert!(!page.contains(spelling), "HTML names {spelling}");
    }

    let payload: Value = serde_json::from_str(tag_body(&page, "hpc-report-data")).expect("payload");
    let model = &payload["model"];
    assert_eq!(model["live"], false);
    assert_eq!(model["archive_label"], "run-archive");
    // Embedded paths keep the placeholder whatever the commands call the root.
    assert_eq!(
        model["stats_output"]["record"]["compose_file"],
        "<archive-root>/compose.yaml"
    );
    let command = payload["cli_command"].as_str().unwrap_or_default();
    assert!(
        command.starts_with("hpc-compose stats --archive-root run-archive --job-id 88055 "),
        "{command}"
    );

    let quick = model["files_inventory"]["quick_commands"]
        .as_array()
        .expect("quick commands");
    assert!(!quick.is_empty());
    for pair in quick {
        let quick_command = pair[1].as_str().unwrap_or_default();
        let words: Vec<&str> = quick_command.split(' ').collect();
        assert_eq!(words[0], "hpc-compose", "{quick_command}");
        assert_eq!(
            words[2..4],
            ["--archive-root", "run-archive"],
            "{quick_command}"
        );
        let out = run_cli(&work, &words[1..]);
        assert!(
            out.status.success(),
            "`{quick_command}` does not run as copied: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

/// The JavaScript port of `time_util::format_gpu_time` gives the strings of
/// the Rust formatter for the values of its unit test
/// (`format_gpu_time_picks_seconds_minutes_or_hours`).
#[test]
fn page_gpu_time_formatter_matches_the_rust_formatter_on_its_table_of_values() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(every_five_seconds(), |_| false, |_| false);
    write_tracked_job(proj, &compose, "88060", &telemetry, Some(5));
    let (_, html) = render_report(proj, "88060");

    // (GPU-seconds as JavaScript writes them, what the Rust formatter prints).
    let table: [(&str, &str); 21] = [
        ("0", "0 GPU-s"),
        ("-0", "0 GPU-s"),
        ("45", "45 GPU-s"),
        ("59.4", "59 GPU-s"),
        // Rounding that reaches the next unit moves up to it.
        ("59.6", "1 GPU-min"),
        ("60", "1 GPU-min"),
        ("89", "1 GPU-min"),
        ("2520", "42 GPU-min"),
        ("3569", "59 GPU-min"),
        ("3570", "1 GPU-h"),
        ("3600", "1 GPU-h"),
        ("9000", "2.5 GPU-h"),
        ("43200", "12 GPU-h"),
        ("43300", "12 GPU-h"),
        ("43560", "12.1 GPU-h"),
        ("1000000", "277.8 GPU-h"),
        ("NaN", "—"),
        ("Infinity", "—"),
        ("-Infinity", "—"),
        ("-1", "—"),
        // Not a number at all: the page has no value to state.
        ("null", "—"),
    ];
    let inputs: Vec<&str> = table.iter().map(|(input, _)| *input).collect();
    let script = format!(
        "console.log(JSON.stringify([{}].map(globalThis.__hpcFormatGpuTime)));",
        inputs.join(", ")
    );
    let test_name = "report_single_run::page_gpu_time_formatter_matches_the_rust_formatter_on_its_table_of_values";
    let Some(js) = run_in_node(
        test_name,
        proj,
        "gpu-time",
        tag_body(&html, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    let printed: Vec<&str> = js
        .as_array()
        .expect("array of strings")
        .iter()
        .map(|value| value.as_str().unwrap_or("<not a string>"))
        .collect();
    for ((input, expected), got) in table.iter().zip(&printed) {
        assert_eq!(got, expected, "format of {input} GPU-seconds");
    }
    assert_eq!(printed.len(), table.len());
    // The fixture's idle GPU time: 8975 GPU-s is 2.5 GPU-h.
    let Some(fixture) = run_in_node(
        test_name,
        proj,
        "gpu-time-fixture",
        tag_body(&html, "hpc-report-app"),
        "console.log(JSON.stringify(globalThis.__hpcFormatGpuTime(8975)));",
    ) else {
        return;
    };
    assert_eq!(fixture, json!("2.5 GPU-h"));
}

/// The page writes durations in the tool's one duration format, the one the
/// CLI, `watch` and the menu bar use (`time_util::format_duration_human`).
#[test]
fn page_duration_formatter_matches_the_rust_formatter_on_its_table_of_values() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: parity\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(every_five_seconds(), |_| false, |_| false);
    write_tracked_job(proj, &compose, "88061", &telemetry, Some(5));
    let (_, html) = render_report(proj, "88061");

    // (seconds as JavaScript writes them, what the Rust formatter prints).
    let table: [(&str, &str); 17] = [
        ("0", "0s"),
        ("44.6", "45s"),
        ("59.4", "59s"),
        // Rounding that reaches the next unit moves up to it.
        ("59.6", "1m"),
        ("65", "1m 05s"),
        ("2280", "38m"),
        ("3599", "59m 59s"),
        ("3600", "1h"),
        ("3660", "1h 01m"),
        ("8040", "2h 14m"),
        ("86399", "23h 59m"),
        ("86400", "1d"),
        ("183600", "2d 03h"),
        ("NaN", "—"),
        ("Infinity", "—"),
        ("-1", "—"),
        ("null", "—"),
    ];
    let inputs: Vec<&str> = table.iter().map(|(input, _)| *input).collect();
    let script = format!(
        "console.log(JSON.stringify([{}].map(globalThis.__hpcFormatDuration)));",
        inputs.join(", ")
    );
    let test_name = "report_single_run::page_duration_formatter_matches_the_rust_formatter_on_its_table_of_values";
    let Some(js) = run_in_node(
        test_name,
        proj,
        "duration",
        tag_body(&html, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    let printed: Vec<&str> = js
        .as_array()
        .expect("array of strings")
        .iter()
        .map(|value| value.as_str().unwrap_or("<not a string>"))
        .collect();
    for ((input, expected), got) in table.iter().zip(&printed) {
        assert_eq!(got, expected, "format of {input} seconds");
    }
    assert_eq!(printed.len(), table.len());
}

/// The helper every browser-parity test runs its script through: it runs the
/// script when the program is installed, fails with instructions when it is
/// not, and skips only when skipping was asked for.
#[test]
fn browser_parity_helper_runs_the_script_or_fails_unless_skipping_was_asked_for() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let script = tmp.path().join("probe.sh");
    fs::write(&script, "echo ran\n").expect("write script");
    // A program that exists stands in for an installed Node.js; whether
    // skipping was asked for makes no difference then.
    for skip_allowed in [false, true] {
        let mut notice = Vec::new();
        let ran = run_node_script_with("sh", skip_allowed, &mut notice, "some_test", &script)
            .expect("the script runs");
        assert!(ran.status.success());
        assert_eq!(String::from_utf8_lossy(&ran.stdout), "ran\n");
        assert!(notice.is_empty());
    }

    let missing = "hpc-compose-test-node-that-is-not-installed";
    let mut notice = Vec::new();
    assert!(
        run_node_script_with(
            missing,
            true,
            &mut notice,
            "some_module::some_test",
            &script
        )
        .is_none(),
        "a missing program is skipped when skipping was asked for"
    );
    let notice = String::from_utf8(notice).expect("utf8");
    assert_eq!(notice.lines().count(), 1, "{notice}");
    assert!(
        notice.starts_with("skipped some_module::some_test: ")
            && notice.contains("HPC_COMPOSE_SKIP_NODE_TESTS=1")
            && notice.ends_with('\n'),
        "{notice}"
    );

    let mut notice_on_failure = Vec::new();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        run_node_script_with(
            missing,
            false,
            &mut notice_on_failure,
            "some_module::some_test",
            &script,
        )
    }))
    .expect_err("a missing program fails the test when skipping was not asked for");
    assert!(notice_on_failure.is_empty());
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
        .unwrap_or_default();
    for expected in [
        "Node.js is required for the browser-parity tests",
        "some_module::some_test",
        "HPC_COMPOSE_SKIP_NODE_TESTS=1",
    ] {
        assert!(message.contains(expected), "{expected}: {message}");
    }
    assert_eq!(SKIP_NODE_TESTS_ENV, "HPC_COMPOSE_SKIP_NODE_TESTS");
}

/// A minimal DOM for running the report page in Node.js: the elements of
/// the report shell, `getElementById`, class selectors and click listeners.
/// `walk(node, pred, out)` and `textOf(node)` help a test read the result.
fn page_dom_prelude(payload_literal: &str) -> String {
    format!(
        r#"const PAYLOAD_TEXT = {payload_literal};
const byId = new Map();
function makeClassList(node) {{
  const set = new Set();
  return {{
    _set: set,
    add(...cls) {{ for (const c of cls) if (c) set.add(c); }},
    remove(...cls) {{ for (const c of cls) set.delete(c); }},
    contains(c) {{ return set.has(c); }},
    toggle(c, force) {{
      if (force === undefined) {{
        if (set.has(c)) {{ set.delete(c); return false; }}
        set.add(c); return true;
      }}
      if (force) set.add(c); else set.delete(c);
      return !!force;
    }}
  }};
}}
function makeNode(tag, id) {{
  const attrs = new Map();
  const listeners = new Map();
  const children = [];
  let textVal = "";
  const node = {{
    tagName: String(tag || "DIV").toUpperCase(),
    id: id || "",
    parentNode: null,
    childNodes: children,
    children,
    style: {{}},
    clientWidth: 900,
    offsetWidth: 200,
    classList: null,
    get className() {{ return Array.from(this.classList._set).join(" "); }},
    set className(v) {{
      this.classList._set.clear();
      for (const part of String(v || "").split(/\s+/)) if (part) this.classList._set.add(part);
    }},
    get textContent() {{
      if (children.length === 0) return textVal;
      return children.map(c => c.textContent).join("");
    }},
    set textContent(v) {{
      children.length = 0;
      textVal = String(v == null ? "" : v);
    }},
    setAttribute(k, v) {{ attrs.set(k, String(v)); if (k === "class") this.className = v; }},
    getAttribute(k) {{ return attrs.has(k) ? attrs.get(k) : null; }},
    appendChild(child) {{
      if (child.parentNode) {{
        const i = child.parentNode.childNodes.indexOf(child);
        if (i >= 0) child.parentNode.childNodes.splice(i, 1);
      }}
      child.parentNode = this;
      children.push(child);
      return child;
    }},
    insertBefore(child, ref) {{
      child.parentNode = this;
      const idx = children.indexOf(ref);
      if (idx >= 0) children.splice(idx, 0, child); else children.push(child);
      return child;
    }},
    remove() {{
      if (!this.parentNode) return;
      const i = this.parentNode.childNodes.indexOf(this);
      if (i >= 0) this.parentNode.childNodes.splice(i, 1);
      this.parentNode = null;
    }},
    contains(target) {{
      if (target === this) return true;
      for (const c of children) if (c.contains && c.contains(target)) return true;
      return false;
    }},
    addEventListener(ev, fn) {{
      if (!listeners.has(ev)) listeners.set(ev, []);
      listeners.get(ev).push(fn);
    }},
    click() {{
      for (const fn of (listeners.get("click") || [])) fn({{ detail: 1, target: this, preventDefault() {{}} }});
    }},
    scrollIntoView() {{}},
    focus() {{}},
    getBoundingClientRect() {{ return {{ left: 0, top: 0, width: 800, height: 100 }}; }}
  }};
  node.classList = makeClassList(node);
  if (id) byId.set(id, node);
  return node;
}}
const body = makeNode("body");
const addTop = (tag, id, cls, txt) => {{
  const n = makeNode(tag, id);
  if (cls) n.className = cls;
  if (txt != null) n.textContent = txt;
  body.appendChild(n);
  return n;
}};
addTop("script", "hpc-report-data", "", PAYLOAD_TEXT);
addTop("button", "hpc-toggle-table", "btn", "Table View");
addTop("section", "hpc-table-view", "card hidden");
addTop("button", "hpc-toggle-preview", "btn", "Print Preview");
addTop("section", "hpc-print-figure", "screen-collapsed");
addTop("button", "hpc-export-svg", "btn", "Export SVG");
addTop("span", "hpc-attn-glyph");
addTop("span", "hpc-mode-pill");
addTop("span", "hpc-status-badge");
addTop("span", "hpc-verify-badge");
addTop("div", "hpc-subtitle");
addTop("section", "hpc-verdict", "verdict hidden");
addTop("section", "hpc-kpi-strip", "kpi-strip");
addTop("main", "hpc-main");
addTop("div", "hpc-brush-drawer", "hidden");
addTop("div", "hpc-tooltip", "hidden");
addTop("section", "hpc-adaptive", "hidden");
addTop("div", "hpc-adaptive-entries");
addTop("div", "hpc-adaptive-live");

function walk(node, pred, out) {{
  if (pred(node)) out.push(node);
  for (const c of (node.childNodes || [])) walk(c, pred, out);
}}
function matchSel(sel) {{
  const out = [];
  if (sel === "[data-fact-ptr]") walk(body, n => n.getAttribute && n.getAttribute("data-fact-ptr") != null, out);
  else if (sel.startsWith(".")) {{
    const cls = sel.slice(1);
    walk(body, n => n.classList && n.classList.contains(cls), out);
  }}
  return out;
}}
globalThis.window = {{
  addEventListener() {{}},
  matchMedia: () => ({{ matches: false, addEventListener() {{}} }}),
  innerWidth: 1200,
  innerHeight: 800,
  devicePixelRatio: 1
}};
globalThis.getComputedStyle = () => ({{ getPropertyValue: () => "", paddingLeft: "20", paddingRight: "20" }});
globalThis.document = {{
  documentElement: makeNode("html"),
  body,
  getElementById: id => byId.get(id) || null,
  querySelector: sel => matchSel(sel)[0] || null,
  querySelectorAll: sel => matchSel(sel),
  createElement: tag => makeNode(tag),
  createElementNS: (_ns, tag) => makeNode(tag),
  createTextNode: txt => ({{ textContent: String(txt), childNodes: [], parentNode: null }}),
  addEventListener() {{}}
}};

function textOf(node) {{
  return node.textContent == null ? "" : String(node.textContent);
}}
"#
    )
}

/// Regression test for B7: clicking a verified `[ref:...]` citation targeting
/// a KPI tile highlights the tile, and clicking one targeting a row inside the
/// hidden `#hpc-table-view` reveals `#hpc-table-view`, sets `aria-pressed`,
/// updates `#hpc-toggle-table` text to `"Hide table view"`, and never throws
/// `ReferenceError: tableHost is not defined`.
#[test]
fn citation_click_highlights_kpi_and_reveals_hidden_table_view_without_reference_error() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: cite-dom\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(every_five_seconds(), |_| false, |_| false);
    write_tracked_job(proj, &compose, "88070", &telemetry, Some(5));

    // Read the exact facts JSON so our annotation citations pass Numbers-by-Reference.
    let stats_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            "88070",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&stats_out);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats_out)).expect("stats json");
    let wall_val = stats_json
        .pointer("/summary/wall_seconds")
        .expect("wall")
        .clone();
    let phase0_dur = stats_json
        .pointer("/phases/phases/0/duration_seconds")
        .expect("phase 0 duration")
        .clone();

    let annotation = json!({
        "schema_version": 1,
        "id": "ann-b7",
        "created_at_unix": T0 + 70,
        "author": "hpc-compose-mcp",
        "kind": "triage",
        "summary": "Observed run duration [ref:wall] with first phase lasting [ref:phase_dur].",
        "provenance": "inferred",
        "citations": [
            {
                "token": "wall",
                "call_id": "stats",
                "json_pointer": "/summary/wall_seconds",
                "provenance": "measured",
                "resolved_value": wall_val,
                "formatted": format!("{}s", wall_val.as_u64().unwrap_or(60))
            },
            {
                "token": "phase_dur",
                "call_id": "stats",
                "json_pointer": "/phases/phases/0/duration_seconds",
                "provenance": "measured",
                "resolved_value": phase0_dur,
                "formatted": format!("{:.0}s", phase0_dur.as_f64().unwrap_or(0.0))
            }
        ],
        "tool_calls": []
    });
    fs::write(
        proj.join(".hpc-compose/88070/annotations.jsonl"),
        format!("{annotation}\n"),
    )
    .expect("write annotations.jsonl");

    let html_path = proj.join("report-88070-ann.html");
    let out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            "88070",
            "--include-annotations",
            "--html",
            html_path.to_str().unwrap(),
        ],
    );
    assert_success(&out);
    let html = fs::read_to_string(&html_path).expect("read report html");
    let payload_text = tag_body(&html, "hpc-report-data");
    let payload: Value = serde_json::from_str(payload_text).expect("payload");
    assert_eq!(
        payload["model"]["annotations"][0]["verification"]["valid"],
        json!(true),
        "annotation must pass Numbers-by-Reference verification: {}",
        payload["model"]["annotations"]
    );

    let app_js = tag_body(&html, "hpc-report-app");
    let payload_literal = serde_json::to_string(payload_text).expect("escape payload string");
    let script_path = proj.join("cite-dom-test.js");
    let prelude = page_dom_prelude(&payload_literal);
    let test_js = format!(
        r#"{prelude}
{app_js}

const cites = document.querySelectorAll(".cite");
const wallCite = cites.find(b => b.getAttribute("data-ptr") === "/summary/wall_seconds");
const phaseCite = cites.find(b => b.getAttribute("data-ptr") === "/phases/phases/0/duration_seconds");
const tableHost = document.getElementById("hpc-table-view");
const toggleBtn = document.getElementById("hpc-toggle-table");

wallCite.click();
const afterWall = {{
  tableHidden: tableHost.classList.contains("hidden"),
  hitPtrs: document.querySelectorAll(".fact-hit").map(n => n.getAttribute("data-fact-ptr")),
  live: document.getElementById("hpc-adaptive-live").textContent
}};

phaseCite.click();
const afterPhase = {{
  tableHidden: tableHost.classList.contains("hidden"),
  togglePressed: toggleBtn.getAttribute("aria-pressed"),
  toggleText: toggleBtn.textContent,
  hitPtrs: document.querySelectorAll(".fact-hit").map(n => n.getAttribute("data-fact-ptr")),
  live: document.getElementById("hpc-adaptive-live").textContent
}};

console.log(JSON.stringify({{ citeCount: cites.length, afterWall, afterPhase }}));
"#
    );
    fs::write(&script_path, test_js).expect("write cite-dom-test.js");
    let Some(output) = run_node_script(
        "report_single_run::citation_click_highlights_kpi_and_reveals_hidden_table_view_without_reference_error",
        &script_path,
    ) else {
        return;
    };
    assert_success(&output);
    let result: Value = serde_json::from_str(&stdout_text(&output)).expect("node json");
    assert_eq!(result["citeCount"], json!(2), "{result}");
    assert_eq!(result["afterWall"]["tableHidden"], json!(true), "{result}");
    assert_eq!(
        result["afterWall"]["hitPtrs"],
        json!(["/summary/wall_seconds"]),
        "{result}"
    );
    assert_eq!(
        result["afterPhase"]["tableHidden"],
        json!(false),
        "citation targeting hidden table row must reveal #hpc-table-view: {result}"
    );
    assert_eq!(
        result["afterPhase"]["togglePressed"],
        json!("true"),
        "{result}"
    );
    assert_eq!(
        result["afterPhase"]["toggleText"],
        json!("Hide table view"),
        "{result}"
    );
    assert_eq!(
        result["afterPhase"]["hitPtrs"],
        json!(["/phases/phases/0"]),
        "{result}"
    );
}

/// Regression test for H16: `integrateRun` classifies window-level allocation
/// evidence so a brush window over a partial-node stretch reports
/// `partial_node_scope`, a window over a gap/stall reports `lower_bound`, and
/// a cleanly covered window reports `complete`.
#[test]
fn browser_integrator_classifies_window_level_allocation_evidence() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: evidence\nservices:\n  app:\n    image: busybox\n",
    );
    let telemetry = RunTelemetry::default().fleet_ticks(
        every_five_seconds(),
        |_| false,
        |s| (20..=30).contains(&s),
    );
    write_tracked_job(proj, &compose, "88071", &telemetry, Some(5));
    let (_, html) = render_report(proj, "88071");
    let payload: Value = serde_json::from_str(tag_body(&html, "hpc-report-data")).expect("payload");
    let script = format!(
        "const model = {model};\n\
         const input = globalThis.__hpcDecodeIntegratorInput(model);\n\
         const summary = model.stats_output.summary;\n\
         const runWin = window => globalThis.__hpcIntegrateRun(input.samples, input.events, {{\n\
           idleThresholdPct: summary.idle_gpu_threshold_pct,\n\
           samplerIntervalSeconds: input.samplerIntervalSeconds,\n\
           wallSeconds: summary.wall_seconds,\n\
           executionSpanRelS: input.executionSpanRelS,\n\
           names: input.names,\n\
           supportsAllocationConclusions: model.supports_allocation_conclusions !== false,\n\
           window\n\
         }}).allocation_evidence;\n\
         console.log(JSON.stringify({{\n\
           clean: runWin([0, 15]),\n\
           crossing: runWin([10, 35]),\n\
           partial_only: runWin([20, 30])\n\
         }}));",
        model = payload["model"],
    );
    let Some(js) = run_in_node(
        "report_single_run::browser_integrator_classifies_window_level_allocation_evidence",
        proj,
        "evidence-88071",
        tag_body(&html, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert_eq!(js["clean"], json!("complete"), "{js}");
    assert_eq!(js["crossing"], json!("lower_bound"), "{js}");
    assert_eq!(js["partial_only"], json!("partial_node_scope"), "{js}");
}

/// A window that lies inside a telemetry gap and ends on the first reading
/// after it saw no sampled interval: neither `stats --window` nor the page's
/// selection statistics may give it a GPU utilization (the reading on its
/// edge would otherwise become its mean).
#[test]
fn window_inside_a_telemetry_gap_has_no_gpu_utilization_in_stats_or_page() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: gap\nservices:\n  app:\n    image: busybox\n",
    );
    write_tracked_job(
        proj,
        &compose,
        "88072",
        &one_gpu_ten_minute_stall(),
        Some(5),
    );
    let windowed = stats_summary(proj, "88072", Some((T0 + 100, T0 + 610)));
    assert!(windowed["gpu_util_pct"].is_null(), "{windowed}");
    assert_eq!(
        windowed["observed_seconds"].as_f64(),
        Some(0.0),
        "{windowed}"
    );
    // The whole run keeps its utilization.
    let whole = stats_summary(proj, "88072", None);
    assert!(whole["gpu_util_pct"]["mean"].is_number(), "{whole}");

    let (_, html) = render_report(proj, "88072");
    let payload: Value = serde_json::from_str(tag_body(&html, "hpc-report-data")).expect("payload");
    let script = format!(
        "const model = {model};\n\
         const input = globalThis.__hpcDecodeIntegratorInput(model);\n\
         const summary = model.stats_output.summary;\n\
         const run = window => globalThis.__hpcIntegrateRun(input.samples, input.events, {{\n\
           idleThresholdPct: summary.idle_gpu_threshold_pct,\n\
           samplerIntervalSeconds: input.samplerIntervalSeconds,\n\
           wallSeconds: summary.wall_seconds,\n\
           executionSpanRelS: input.executionSpanRelS,\n\
           names: input.names,\n\
           supportsAllocationConclusions: model.supports_allocation_conclusions !== false,\n\
           window\n\
         }});\n\
         console.log(JSON.stringify({{ gap: run([100, 610]), whole: run(null) }}));",
        model = payload["model"],
    );
    let Some(js) = run_in_node(
        "report_single_run::window_inside_a_telemetry_gap_has_no_gpu_utilization_in_stats_or_page",
        proj,
        "gap-88072",
        tag_body(&html, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert!(js["gap"]["gpu_util_pct"].is_null(), "{js}");
    assert_eq!(js["gap"]["observed_seconds"].as_f64(), Some(0.0), "{js}");
    assert!(js["whole"]["gpu_util_pct"]["mean"].is_number(), "{js}");
}

/// A run whose service failed before becoming ready, so that the service
/// waiting on it never started: the page states both before any telemetry,
/// draws no lane for the service that never ran, withholds "all ready" and
/// lists both ahead of the telemetry findings.
#[test]
fn page_names_the_failed_and_the_never_started_service_and_draws_no_lane_for_it() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let config = "name: blocked\nservices:\n  cache:\n    image: busybox\n  inference:\n    image: busybox\n    depends_on:\n      cache:\n        condition: service_started\n  benchmark:\n    image: busybox\n    depends_on:\n      inference:\n        condition: service_started\n";
    let compose = write_compose(proj, "compose.yaml", config);
    let telemetry = RunTelemetry::default().fleet_ticks(every_five_seconds(), |_| false, |_| false);
    write_tracked_job_files(
        proj,
        &compose,
        &TrackedJobFiles {
            job_id: "88073",
            started_at: T0,
            finished_at: T0 + telemetry.last_step,
            completed: false,
            config_snapshot_yaml: config,
            gpu_jsonl: &telemetry.gpu,
            coverage_jsonl: &telemetry.coverage,
            sampler_meta: Some(json!({
                "interval_seconds": 5,
                "collectors": [{"name": "gpu", "enabled": true, "available": true}]
            })),
            host: None,
        },
    );
    let state = json!({
        "state_schema_version": 1,
        "job_status": "failed",
        "job_started_at": T0,
        "job_finished_at": T0 + telemetry.last_step,
        "services": [
            {"service_name": "cache", "started_at": T0, "ready_at": T0 + 5,
             "finished_at": T0 + 60, "readiness_configured": true, "healthy": true,
             "completed_successfully": true, "last_exit_code": 0},
            {"service_name": "inference", "started_at": T0 + 5, "finished_at": T0 + 40,
             "readiness_configured": true, "healthy": false, "last_exit_code": 137},
            {"service_name": "benchmark", "readiness_configured": false}
        ]
    });
    fs::write(
        proj.join(".hpc-compose/88073/state.json"),
        state.to_string(),
    )
    .expect("state.json");
    let (_, html) = render_report(proj, "88073");
    let payload_text = tag_body(&html, "hpc-report-data");
    let payload_literal = serde_json::to_string(payload_text).expect("escape payload string");
    let script_path = proj.join("blocked-dom-test.js");
    let test_js = format!(
        r#"{prelude}
{app_js}
const byClass = c => {{ const out = []; walk(body, n => n.classList && n.classList.contains(c), out); return out; }};
console.log(JSON.stringify({{
  verdict: textOf(document.getElementById("hpc-verdict")),
  kpi: textOf(document.getElementById("hpc-kpi-strip")),
  emptyLanes: byClass("gantt-track-empty").length,
  lanes: byClass("gantt-track").length,
  diagnostics: byClass("diag").map(textOf)
}}));
"#,
        prelude = page_dom_prelude(&payload_literal),
        app_js = tag_body(&html, "hpc-report-app"),
    );
    fs::write(&script_path, test_js).expect("write blocked-dom-test.js");
    let Some(output) = run_node_script(
        "report_single_run::page_names_the_failed_and_the_never_started_service_and_draws_no_lane_for_it",
        &script_path,
    ) else {
        return;
    };
    assert_success(&output);
    let result: Value = serde_json::from_str(&stdout_text(&output)).expect("node json");
    let verdict = result["verdict"].as_str().unwrap_or_default();
    assert!(
        verdict.contains("inference failed (exit 137), benchmark never started; GPUs"),
        "{result}"
    );
    assert!(
        result["kpi"]
            .as_str()
            .unwrap_or_default()
            .contains("never all ready"),
        "{result}"
    );
    assert_eq!(result["lanes"], json!(3), "{result}");
    assert_eq!(result["emptyLanes"], json!(1), "{result}");
    // The services lead the diagnostics, ahead of the telemetry findings.
    let diagnostics = &result["diagnostics"];
    let text = |i: usize| diagnostics[i].as_str().unwrap_or_default().to_string();
    assert!(text(0).contains("inference failed · exit 137"), "{result}");
    assert!(
        text(0).contains("which alone does not establish a cause"),
        "{result}"
    );
    assert!(text(1).contains("benchmark never started"), "{result}");
    assert!(text(1).contains("It waited on inference"), "{result}");
}

#[test]
fn single_run_report_html_svg_window_csp_node_self_verify_and_bundle_round_trip() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: report-bench\nservices:\n  app:\n    image: busybox\n    command: [\"sh\", \"-c\", \"true\"]\n",
    );
    write_report_tracked_job(
        proj,
        &compose,
        &ReportJobFixtureSpec {
            job_id: "77001",
            gpu_model: "NVIDIA A100-80GB",
            tp_size: "1",
            failed: false,
            with_outage: true,
            power_w: 250.0,
            hostname: "gpu-secret-node-99",
        },
    );

    // 1. Export bundle with --report --ro-crate and verify SHA256SUMS + tamper rejection.
    let bundle_dir = proj.join("bundle-77001");
    let exp = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "77001",
            "--out",
            bundle_dir.to_str().unwrap(),
            "--report",
            "--ro-crate",
            "--format",
            "json",
        ],
    );
    assert_success(&exp);
    let exp_json: Value = serde_json::from_str(&stdout_text(&exp)).expect("export json");
    assert_eq!(exp_json["export"]["receipt"]["report_included"], true);
    let report_in_bundle = bundle_dir.join("report.html");
    assert!(report_in_bundle.is_file());
    let sums = fs::read_to_string(bundle_dir.join("SHA256SUMS")).expect("SHA256SUMS");
    assert!(sums.contains("  report.html\n"));

    let ver = run_cli(
        proj,
        &["jobs", "export", "--verify", bundle_dir.to_str().unwrap()],
    );
    assert_success(&ver);

    // Tamper 1 byte of report.html -> verify MUST fail, then restore.
    let orig_report = fs::read(&report_in_bundle).expect("orig report");
    let mut tampered = orig_report.clone();
    tampered.push(b' ');
    fs::write(&report_in_bundle, &tampered).expect("write tampered");
    let ver_fail = run_cli(
        proj,
        &["jobs", "export", "--verify", bundle_dir.to_str().unwrap()],
    );
    assert_failure(&ver_fail);
    fs::write(&report_in_bundle, &orig_report).expect("restore report");

    // 2. Deterministic offline stats --html & --svg.
    let h1 = proj.join("run1.html");
    let h2 = proj.join("run2.html");
    let s1 = proj.join("run1.svg");
    let s2 = proj.join("run2.svg");
    for (hp, sp) in [(&h1, &s1), (&h2, &s2)] {
        let out = run_cli(
            proj,
            &[
                "--offline",
                "stats",
                "--archive-root",
                bundle_dir.to_str().unwrap(),
                "--job-id",
                "77001",
                "--html",
                hp.to_str().unwrap(),
                "--svg",
                sp.to_str().unwrap(),
            ],
        );
        assert_success(&out);
    }
    let html1 = fs::read_to_string(&h1).expect("html1");
    let html2 = fs::read_to_string(&h2).expect("html2");
    let svg1 = fs::read_to_string(&s1).expect("svg1");
    let svg2 = fs::read_to_string(&s2).expect("svg2");
    assert_eq!(
        html1, html2,
        "offline HTML must be byte-for-byte deterministic"
    );
    assert_eq!(svg1, svg2, "SVG figure must be byte-for-byte deterministic");

    // 3. CSP, zero-CDN, MIT attribution, XSS escaping, and SVG contract assertions.
    assert_zero_cdn_and_valid_csp(&html1);
    assert!(!html1.contains("gpu-secret-node-99"));
    assert!(svg1.contains("id=\"hpc-hatch-unobserved\""));
    assert!(svg1.contains("<metadata>"));
    assert!(svg1.contains("Power W"));
    assert!(svg1.matches("M").count() >= 2);

    // 4. Verbatim CLI JSON equality: embedded model.stats_output == stats --summary --by-phase --format json.
    let data_raw = tag_body(&html1, "hpc-report-data");
    assert!(!data_raw.contains("</script>"));
    let embedded: Value = serde_json::from_str(data_raw).expect("embedded payload json");
    let cli_stats = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--job-id",
            "77001",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&cli_stats);
    let mut cli_stats_json: Value =
        serde_json::from_str(&stdout_text(&cli_stats)).expect("cli stats");
    // The CLI names the directory the bundle sits in; the page states it as
    // `<archive-root>`, so the same bundle renders the same bytes anywhere.
    // Everything else is equal verbatim.
    let bundle_spellings = [
        fs::canonicalize(&bundle_dir)
            .expect("canonical bundle dir")
            .to_string_lossy()
            .into_owned(),
        bundle_dir.to_string_lossy().into_owned(),
    ];
    assert!(stdout_text(&cli_stats).contains(&bundle_spellings[0]));
    assert!(
        bundle_spellings
            .iter()
            .all(|spelling| !html1.contains(spelling))
    );
    state_bundle_dir_as_archive_root(&mut cli_stats_json, &bundle_spellings);
    assert_eq!(
        embedded["model"]["stats_output"], cli_stats_json,
        "embedded stats_output must equal CLI --format json with the bundle directory stated as <archive-root>"
    );

    // 5. Execute the embedded JS self-verification integrator in Node.js.
    // Without Node.js this step fails the test unless skipping the
    // browser-parity tests was asked for (see `run_node_script`); the steps
    // after it do not need Node.js and run either way.
    let app_js = tag_body(&html1, "hpc-report-app");
    let runner = proj.join("verify_js.mjs");
    let model_json = serde_json::to_string(&embedded["model"]).unwrap();
    fs::write(
        &runner,
        format!(
            "{app_js}\nconst m = {model_json};\nconst ok = globalThis.__hpcVerifySingleRun(m);\nif (!ok.verified) {{ console.error('expected verified', ok); process.exit(1); }}\nm.stats_output.summary.gpu_energy_wh = (m.stats_output.summary.gpu_energy_wh || 0) + 5.0;\nconst bad = globalThis.__hpcVerifySingleRun(m);\nif (bad.verified) {{ console.error('expected mismatch on tamper', bad); process.exit(2); }}\n"
        ),
    )
    .expect("write runner");
    if let Some(node_out) = run_node_script(
        "report_single_run::single_run_report_html_svg_window_csp_node_self_verify_and_bundle_round_trip",
        &runner,
    ) {
        assert!(
            node_out.status.success(),
            "JS self-verification failed: {}",
            String::from_utf8_lossy(&node_out.stderr)
        );
    }

    // 6. Verify stats --window <start>..<end> works on the archive.
    let win_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--job-id",
            "77001",
            "--window",
            "1765100000..1765100020",
            "--format",
            "json",
        ],
    );
    assert_success(&win_out);
    let win_json: Value = serde_json::from_str(&stdout_text(&win_out)).expect("win json");
    assert!(win_json["notes"].as_array().unwrap().iter().any(|n| {
        n.as_str()
            .unwrap_or("")
            .contains("window clipped to 1765100000..1765100020")
    }));

    // 7. Live unredacted stats --html inherits publish-safe redaction (no raw hostname).
    let live_html_path = proj.join("live.html");
    let live_out = run_cli(
        proj,
        &[
            "stats",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "77001",
            "--html",
            live_html_path.to_str().unwrap(),
        ],
    );
    assert_success(&live_out);
    let live_html = fs::read_to_string(&live_html_path).expect("live html");
    assert!(!live_html.contains("gpu-secret-node-99"));
    assert!(!live_html.contains("GPU-SECRET-UUID-0001"));
}
#[test]
fn report_annotations_default_omission_opt_in_export_and_html_quarantine() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let proj = tmpdir.path();
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(proj, cache_root.path());
    write_report_tracked_job(
        proj,
        &compose,
        &ReportJobFixtureSpec {
            job_id: "89001",
            gpu_model: "NVIDIA A100-SXM4-80GB",
            tp_size: "1",
            failed: false,
            with_outage: false,
            power_w: 200.0,
            hostname: "hkn0421",
        },
    );
    let job_root = proj.join(".hpc-compose/89001");
    let stats_out = run_cli(
        proj,
        &[
            "stats",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "89001",
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&stats_out);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats_out)).expect("stats json");
    let expected_wh = stats_json["summary"]["gpu_energy_wh"]
        .as_f64()
        .expect("gpu_energy_wh");

    let valid_ann = hpc_compose::job::JobAnnotationRecord {
        schema_version: hpc_compose::job::ANNOTATION_SCHEMA_VERSION,
        id: "ann-ok".to_string(),
        created_at_unix: 1_765_100_070,
        author: "hpc-compose-mcp".to_string(),
        kind: hpc_compose::job::AnnotationKind::Triage,
        trigger: Some("phase.overrun".to_string()),
        summary: "Observed GPU energy during steady compute was [ref:energy].".to_string(),
        provenance: hpc_compose::job::ProvenanceClass::Inferred,
        model_id: Some("offline-fixture".to_string()),
        citations: vec![hpc_compose::job::AnnotationCitation {
            token: "energy".to_string(),
            call_id: "c1".to_string(),
            json_pointer: "/summary/gpu_energy_wh".to_string(),
            provenance: hpc_compose::job::ProvenanceClass::Measured,
            resolved_value: serde_json::json!(expected_wh),
            formatted: format!("{expected_wh:.2} Wh"),
        }],
        tool_calls: vec![hpc_compose::job::AnnotationToolCallReceipt {
            call_id: "c1".to_string(),
            tool: "stats".to_string(),
            args_summary: "--summary --by-phase --node hkn0421".to_string(),
            payload_bytes: 256,
            included_log_text: false,
            result_sha256: Some("deadbeef".to_string()),
        }],
        draft: Some(hpc_compose::job::AnnotationDraftArtifact {
            kind: hpc_compose::job::DraftArtifactKind::Phases,
            yaml: "slurm:\n  phases: []\n".to_string(),
            verified_locally: true,
            verification_summary: Some("doctor phases matched cleanly".to_string()),
            cache_key: None,
        }),
        snooze_until_unix: None,
    };
    let bad_ann = hpc_compose::job::JobAnnotationRecord {
        id: "ann-bad".to_string(),
        summary: "Hallucinated energy was 999.9 Wh with no citation.".to_string(),
        citations: Vec::new(),
        ..valid_ann.clone()
    };
    let ann_path = job_root.join("annotations.jsonl");
    hpc_compose::job::append_annotation_jsonl(&ann_path, &valid_ann).expect("append valid");
    hpc_compose::job::append_annotation_jsonl(&ann_path, &bad_ann).expect("append bad");

    // 1. Default jobs export --report MUST omit annotations.jsonl.
    let def_bundle = proj.join("bundle-default");
    assert_success(&run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "89001",
            "--out",
            def_bundle.to_str().unwrap(),
            "--report",
        ],
    ));
    assert!(
        !def_bundle
            .join(".hpc-compose/89001/annotations.jsonl")
            .exists()
    );
    let def_html = fs::read_to_string(def_bundle.join("report.html")).expect("default report");
    let def_data: Value =
        serde_json::from_str(tag_body(&def_html, "hpc-report-data")).expect("default payload");
    assert!(
        def_data["model"].get("annotations").is_none(),
        "default report.html must omit annotations"
    );

    // 2. Opt-in jobs export --report --include-annotations seals & scrubs annotations.jsonl.
    let opt_bundle = proj.join("bundle-optin");
    assert_success(&run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--job-id",
            "89001",
            "--out",
            opt_bundle.to_str().unwrap(),
            "--report",
            "--include-annotations",
        ],
    ));
    assert!(
        opt_bundle
            .join(".hpc-compose/89001/annotations.jsonl")
            .exists()
    );
    assert_success(&run_cli(
        proj,
        &["jobs", "export", "--verify", opt_bundle.to_str().unwrap()],
    ));
    let opt_html = fs::read_to_string(opt_bundle.join("report.html")).expect("opt-in report");
    assert_zero_cdn_and_valid_csp(&opt_html);
    assert!(
        !opt_html.contains("hkn0421"),
        "raw hostname in annotations must be scrubbed before embedding"
    );
    let opt_data: Value =
        serde_json::from_str(tag_body(&opt_html, "hpc-report-data")).expect("opt-in payload");
    let anns = opt_data["model"]["annotations"]
        .as_array()
        .expect("annotations array");
    assert_eq!(anns.len(), 2);
    assert_eq!(anns[0]["verification"]["valid"], true, "anns={anns:?}");
    assert_eq!(anns[1]["verification"]["valid"], false);
    assert_eq!(anns[1]["verification"]["unbound_numbers"][0], "999.9");
}
