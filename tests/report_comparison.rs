//! The multi-run comparison report against `hpc-compose` itself.
//!
//! The page recomputes everything that depends on which runs are counted
//! (`analyzeComparison` and `alignOverlay` in the page script) when the reader
//! leaves a run out. That copy must be the algorithm of
//! `report::comparison::analyze_selection`: on the runs counted by default it
//! must state exactly what the report carries, and with one run left out
//! exactly what `hpc-compose diff` reports for the runs that remain. The
//! report itself must be the same bytes on every rendering and name no path
//! of the machine it was rendered on.
//!
//! The page script runs in Node.js, so the parity test needs `node` on
//! `PATH`; without it the test fails unless `HPC_COMPOSE_SKIP_NODE_TESTS=1`
//! asks for it to be skipped (see `support::run_node_script`).

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::support::*;

/// Start of every synthetic run (2025-12-07T09:33:20Z).
const T0: u64 = 1_765_100_000;
/// Start of the day of [`T0`] in UTC.
const T0_DAY: u64 = 1_765_065_600;
/// The primary factor of every sweep here.
const FACTOR: &str = "services.app.environment.TP_SIZE";
/// Driver of the runs that differ in nothing but their factor level.
const DRIVER: &str = "570.124.06";
/// An older driver, which makes the runs that use it differ in more than
/// their factor level.
const OLD_DRIVER: &str = "565.57.01";

/// One finished run of a `TP_SIZE` sweep on one node with one GPU, sampled
/// every 5 s at a constant utilization and board power.
#[derive(Clone, Copy)]
struct SweepRun {
    job_id: &'static str,
    tp_size: &'static str,
    wall_s: u64,
    /// Seconds between the last sample and the end of the job; `wall_s`
    /// minus the tail is a multiple of the 5 s interval.
    tail_s: u64,
    util_pct: u32,
    power_w: u32,
    driver: &'static str,
    completed: bool,
}

impl SweepRun {
    const fn new(
        job_id: &'static str,
        tp_size: &'static str,
        wall_s: u64,
        tail_s: u64,
        util_pct: u32,
        power_w: u32,
    ) -> Self {
        Self {
            job_id,
            tp_size,
            wall_s,
            tail_s,
            util_pct,
            power_w,
            driver: DRIVER,
            completed: true,
        }
    }

    const fn with_driver(self, driver: &'static str) -> Self {
        Self { driver, ..self }
    }

    const fn failed(self) -> Self {
        Self {
            completed: false,
            ..self
        }
    }
}

fn utc_iso(unix: u64) -> String {
    let s = unix - T0_DAY;
    format!(
        "2025-12-07T{:02}:{:02}:{:02}Z",
        s / 3600,
        s / 60 % 60,
        s % 60
    )
}

/// Writes the compose file of the sweep in `proj` and every run in `runs` as
/// a tracked job of that project.
fn write_sweep(proj: &Path, runs: &[SweepRun]) -> PathBuf {
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: sweep\nservices:\n  app:\n    image: busybox\n",
    );
    for run in runs {
        let last_sample = run.wall_s - run.tail_s;
        assert_eq!(last_sample % 5, 0, "{}: samples every 5 s", run.job_id);
        let mut gpu = String::new();
        let mut coverage = String::new();
        for step in (0..=last_sample).step_by(5) {
            let at = utc_iso(T0 + step);
            let sample = json!({
                "sampled_at": at, "node": "node-a", "index": "0", "uuid": "GPU-0",
                "utilization_gpu": run.util_pct.to_string(), "memory_used_mib": "40960",
                "memory_total_mib": "81920", "power_draw_w": format!("{}.0", run.power_w),
                "power_limit_w": "700.0"
            });
            gpu.push_str(&format!("{sample}\n"));
            let tick = json!({
                "sampled_at": at, "ts": T0 + step, "collector": "gpu", "scope": "allocation",
                "expected_nodes": 1, "observed_nodes": 1, "degraded": false
            });
            coverage.push_str(&format!("{tick}\n"));
        }
        // An empty TP_SIZE is a run that does not set it at all.
        let config = if run.tp_size.is_empty() {
            "name: sweep\nservices:\n  app:\n    image: busybox\n".to_string()
        } else {
            format!(
                "name: sweep\nservices:\n  app:\n    image: busybox\n    environment:\n      TP_SIZE: \"{}\"\n",
                run.tp_size
            )
        };
        write_tracked_job_files(
            proj,
            &compose,
            &TrackedJobFiles {
                job_id: run.job_id,
                started_at: T0,
                finished_at: T0 + run.wall_s,
                completed: run.completed,
                config_snapshot_yaml: &config,
                gpu_jsonl: &gpu,
                coverage_jsonl: &coverage,
                sampler_meta: Some(json!({
                    "interval_seconds": 5,
                    "collectors": [{
                        "name": "gpu", "enabled": true, "available": true,
                        "coverage": {
                            "scope": "allocation", "expected_nodes": 1, "observed_nodes": 1,
                            "degraded": false, "notes": []
                        }
                    }]
                })),
                host: Some(json!({
                    "schema_version": 1,
                    "captured_at_unix": T0,
                    "nodelist": "node-a",
                    "node_count": 1,
                    "primary_node": "node-a",
                    "kernel": "6.8.0",
                    "arch": "x86_64",
                    "slurm_version": "25.11.2",
                    "gpus": [{
                        "vendor": "nvidia", "name": "NVIDIA H100 80GB HBM3",
                        "driver_version": run.driver, "memory_total_mib": 81920
                    }]
                })),
            },
        );
    }
    compose
}

fn job_list(runs: &[SweepRun]) -> String {
    runs.iter().map(|r| r.job_id).collect::<Vec<_>>().join(",")
}

/// Renders the comparison of `runs` from the project at `proj` and returns
/// the page.
fn render_comparison(proj: &Path, runs: &[SweepRun], name: &str) -> String {
    let path = proj.join(format!("{name}.html"));
    let jobs = job_list(runs);
    let out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            &jobs,
            "--archive-root",
            proj.to_str().unwrap(),
            "--factor",
            FACTOR,
            "--html",
            path.to_str().unwrap(),
        ],
    );
    assert_success(&out);
    fs::read_to_string(&path).expect("comparison html")
}

fn model_of(page: &str) -> Value {
    let payload: Value = serde_json::from_str(tag_body(page, "hpc-report-data")).expect("payload");
    assert_eq!(payload["mode"], "comparison");
    payload["model"].clone()
}

#[test]
fn comparison_counts_runs_from_unrounded_node_time() {
    let tmp = tempfile::tempdir().unwrap();
    let runs = [
        SweepRun::new("60101", "1", 5000, 270, 50, 200),
        SweepRun::new("60102", "1", 5000, 250, 50, 200),
        SweepRun::new("60103", "2", 5000, 10, 50, 200),
    ];
    write_sweep(tmp.path(), &runs);
    let model = model_of(&render_comparison(tmp.path(), &runs, "uptime"));
    let coverage = model["diff_matrix_output"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["section"] == "evidence" && row["path"] == "coverage_ratio")
        .expect("numeric evidence in the comparison matrix");
    assert_eq!(coverage["values"], json!(["0.946", "0.95", "0.998"]));
    for (index, ratio, counted) in [(0, 0.946, false), (1, 0.95, true), (2, 0.998, true)] {
        let run = &model["run_inclusions"][index];
        assert_eq!(run["coverage_ratio"], ratio);
        assert_eq!(run["evidence"]["telemetry_uptime_ratio"], ratio);
        assert_eq!(run["included_by_default"], counted);
        assert_eq!(run["gpu_energy_evidence"], "lower_bound");
        assert_eq!(
            model["runs"][index]["sampling"]["telemetry_uptime_pct"],
            ratio * 100.0
        );
    }
    assert_eq!(
        model["run_inclusions"][0]["exclusion_reasons"],
        json!(["telemetry uptime 94.6 % is below the 95 % needed"])
    );
}

#[test]
fn browser_overlay_respects_sample_spans_and_gaps_on_long_runs() {
    let tmp = tempfile::tempdir().unwrap();
    let runs = [
        SweepRun::new("60111", "1", 60, 0, 80, 200),
        SweepRun::new("60112", "2", 60, 0, 80, 200),
    ];
    write_sweep(tmp.path(), &runs);
    let page = render_comparison(tmp.path(), &runs, "long-overlay");
    // Exercise the page's actual re-alignment code with known raw and reduced
    // intervals. Check independently calculated values, not just Rust parity.
    let script = r#"
        function measure(count, stride, gap) {
            const ticks = [];
            const segment = (from, to) => {
                for (let i = from; i < to; i += stride) {
                    const n = Math.min(stride, to - i);
                    const ts_unix = (i + Math.floor(n / 2)) * 5;
                    const bucket = stride === 1 ? null : { start_unix: i * 5, end_unix: (i + n - 1) * 5 };
                    ticks.push({ts_unix, bucket, gpu_util_mean_pct: 80, gpu_power_total_w: 200, vram_used_mib: 4096});
                }
            };
            if (gap) {
                segment(0, 30001);
                ticks.push({ts_unix: 150010, cpu_util_mean_pct: gap === "gpu" ? 45 : null});
                segment(30004, count);
            } else {
                segment(0, count);
            }
            const run = {job_id: "one", t0_unix: 0, t_end_unix: (count - 1) * 5, ticks, interval_seconds: 5};
            if (gap === "gpu") {
                run.coverage_windows = [{collector: "gpu", start_unix: 150010, end_unix: 150020, observed_fraction: 0}];
            }
            const overlay = globalThis.__hpcAlignOverlay({runs: [run], overlay: {sampler_interval_seconds: 5}}, "job_start", [true]);
            const grid = overlay.grid_rel_s;
            const trace = overlay.runs[0];
            const missing = grid.filter((t, i) => trace.gpu_util_pct[i] !== 80
                || trace.gpu_power_w[i] !== 200 || trace.vram_used_gib[i] !== 4);
            return [overlay.resample_interval_seconds, grid.length, grid[grid.length - 1], missing];
        }
        console.log(JSON.stringify([measure(50000, 1, false), measure(50001, 12, false),
            measure(60000, 15, false), measure(60000, 14, true), measure(60000, 14, "gpu")]));
    "#;
    let Some(js) = run_in_node(
        "report_comparison::browser_overlay_respects_sample_spans_and_gaps_on_long_runs",
        tmp.path(),
        "long-overlay",
        tag_body(&page, "hpc-report-app"),
        script,
    ) else {
        return;
    };
    assert_eq!(
        js,
        json!([
            [63, 3970, 249995, []],
            [63, 3970, 250000, []],
            [75, 4001, 299995, []],
            [75, 4002, 299995, [150010]],
            [75, 4002, 299995, [150010]],
        ])
    );
}

/// Whether two JSON values state the same thing: numbers compared as `f64`
/// (JavaScript writes `1440` where Rust writes `1440.0`), and an absent
/// object member the same as `null`.
fn same_json(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same_json(p, q))
        }
        (Value::Object(x), Value::Object(y)) => x.keys().chain(y.keys()).all(|key| {
            same_json(
                x.get(key).unwrap_or(&Value::Null),
                y.get(key).unwrap_or(&Value::Null),
            )
        }),
        _ => a == b,
    }
}

fn assert_same(what: &str, browser: &Value, rust: &Value) {
    assert!(
        same_json(browser, rust),
        "{what}: the page computes\n{}\nbut hpc-compose computed\n{}",
        serde_json::to_string_pretty(browser).unwrap(),
        serde_json::to_string_pretty(rust).unwrap()
    );
}

/// `value` with the members `keys` removed from every object in it.
fn without(value: &Value, keys: &[&str]) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(|v| without(v, keys)).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .filter(|(key, _)| !keys.contains(&key.as_str()))
                .map(|(key, v)| (key.clone(), without(v, keys)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `(path, role, note)` of every matrix row that differs among the counted
/// runs, sorted.
fn differing_rows(rows: &Value) -> Vec<String> {
    let mut out: Vec<String> = rows
        .as_array()
        .expect("factor rows")
        .iter()
        .filter(|row| row["differs_among_included"] == true)
        .map(|row| format!("{} · {} · {}", row["path"], row["role"], row["note"]))
        .collect();
    out.sort();
    out
}

/// One shape of the parity test: the runs, the verdict `hpc-compose` must
/// reach on the runs counted by default, the run the reader then leaves
/// out, and the verdict without it.
struct ParityShape {
    name: &'static str,
    runs: Vec<SweepRun>,
    default_verdict: &'static str,
    left_out: &'static str,
    reduced_verdict: &'static str,
}

fn parity_shapes() -> Vec<ParityShape> {
    vec![
        // Three runs per level that differ in nothing but TP_SIZE and in
        // sampler tails of 1 to 3 s: a Welch interval decides.
        ParityShape {
            name: "three_versus_three_clean",
            runs: vec![
                SweepRun::new("61001", "1", 603, 3, 41, 200),
                SweepRun::new("61002", "2", 452, 2, 65, 262),
                SweepRun::new("61003", "1", 611, 1, 42, 205),
                SweepRun::new("61004", "2", 461, 1, 66, 255),
                SweepRun::new("61005", "1", 592, 2, 40, 198),
                SweepRun::new("61006", "2", 455, 0, 64, 268),
            ],
            default_verdict: "significant",
            left_out: "61006",
            reduced_verdict: "range_only",
        },
        // Two runs per level on one driver, and a pair of TP_SIZE=1 runs on
        // an older driver: the driver mix differs between the levels.
        ParityShape {
            name: "two_versus_two_and_a_confounded_pair",
            runs: vec![
                SweepRun::new("62001", "1", 600, 0, 41, 200),
                SweepRun::new("62002", "2", 450, 0, 65, 262),
                SweepRun::new("62003", "1", 606, 1, 42, 204),
                SweepRun::new("62004", "2", 457, 2, 66, 258),
                SweepRun::new("62005", "1", 641, 1, 39, 210).with_driver(OLD_DRIVER),
                SweepRun::new("62006", "1", 652, 2, 40, 212).with_driver(OLD_DRIVER),
            ],
            default_verdict: "confounded",
            left_out: "62005",
            reduced_verdict: "confounded",
        },
        // Four against three counted runs (a failed run is left out by
        // default), one of the three with an unobserved tail of 15 s, beyond
        // max(2 sampling intervals, 1 % of its wall time): that difference in
        // measurement quality confounds the comparison until the run is left
        // out.
        ParityShape {
            name: "unbalanced_with_a_long_tail_and_a_failed_run",
            runs: vec![
                SweepRun::new("63001", "1", 603, 3, 41, 200),
                SweepRun::new("63002", "1", 611, 1, 42, 206),
                SweepRun::new("63003", "2", 452, 2, 65, 262),
                SweepRun::new("63004", "1", 597, 2, 40, 199),
                SweepRun::new("63005", "2", 458, 3, 66, 257),
                SweepRun::new("63006", "1", 606, 1, 41, 203),
                SweepRun::new("63007", "2", 455, 15, 64, 266),
                SweepRun::new("63008", "2", 449, 4, 63, 261).failed(),
            ],
            default_verdict: "confounded",
            left_out: "63007",
            reduced_verdict: "range_only",
        },
        // The TP_SIZE=1 runs on the older driver, and one TP_SIZE=2 run with
        // a long unobserved tail: two fields confound, and the sentence names
        // the hardware before the measurement.
        ParityShape {
            name: "driver_and_tail_confound_together",
            runs: vec![
                SweepRun::new("64101", "1", 603, 3, 41, 200).with_driver(OLD_DRIVER),
                SweepRun::new("64102", "2", 452, 2, 65, 262),
                SweepRun::new("64103", "1", 611, 1, 42, 206).with_driver(OLD_DRIVER),
                SweepRun::new("64104", "2", 455, 15, 64, 266),
                SweepRun::new("64105", "1", 597, 2, 40, 199).with_driver(OLD_DRIVER),
                SweepRun::new("64106", "2", 458, 3, 66, 257),
            ],
            default_verdict: "confounded",
            left_out: "64104",
            reduced_verdict: "confounded",
        },
    ]
}

#[test]
fn page_analysis_equals_the_rust_analysis_on_the_default_set_and_with_a_run_left_out() {
    let test_name = "report_comparison::page_analysis_equals_the_rust_analysis_on_the_default_set_and_with_a_run_left_out";
    for shape in parity_shapes() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let proj = tmp.path();
        write_sweep(proj, &shape.runs);
        let page = render_comparison(proj, &shape.runs, "all");
        let model = model_of(&page);
        let remaining: Vec<SweepRun> = shape
            .runs
            .iter()
            .copied()
            .filter(|r| r.job_id != shape.left_out)
            .collect();
        let reduced_model = model_of(&render_comparison(proj, &remaining, "reduced"));
        assert_eq!(
            model["verdict"]["id"], shape.default_verdict,
            "{}: {}",
            shape.name, model["verdict"]
        );
        assert_eq!(
            reduced_model["verdict"]["id"], shape.reduced_verdict,
            "{}: {}",
            shape.name, reduced_model["verdict"]
        );

        let left_out_index = shape
            .runs
            .iter()
            .position(|r| r.job_id == shape.left_out)
            .expect("left-out run");
        let script = format!(
            "const model = {model};\n\
             const counted = model.run_inclusions.map(r => r.included_by_default === true);\n\
             const reduced = counted.slice();\n\
             reduced[{left_out_index}] = false;\n\
             console.log(JSON.stringify({{\n\
               default_analysis: globalThis.__hpcAnalyzeComparison(model, counted),\n\
               default_overlay: globalThis.__hpcAlignOverlay(model, model.overlay.anchor_label, counted),\n\
               reduced_analysis: globalThis.__hpcAnalyzeComparison(model, reduced)\n\
             }}));"
        );
        let Some(js) = run_in_node(
            test_name,
            proj,
            shape.name,
            tag_body(&page, "hpc-report-app"),
            &script,
        ) else {
            return;
        };

        // The default set: everything the report carries, member for member.
        let browser = &js["default_analysis"];
        for part in [
            "verdict",
            "contrasts",
            "confounders",
            "aggregates",
            "factor_rows",
            "confounder_count",
            "identical_field_count",
            "excluded_only_field_count",
            "measurement_tolerance_count",
        ] {
            assert_same(
                &format!("{}: {part}", shape.name),
                &browser[part],
                &model[part],
            );
        }
        assert_same(
            &format!("{}: overlay", shape.name),
            &js["default_overlay"],
            &model["overlay"],
        );

        // One run left out: what `hpc-compose diff` reports without it. The
        // totals of runs per group still count the run that was left out,
        // and rows that differed only through it are not in the smaller
        // matrix at all; everything else is the same.
        let browser = &js["reduced_analysis"];
        for part in ["verdict", "contrasts", "confounders"] {
            assert_same(
                &format!("{}, {} left out: {part}", shape.name, shape.left_out),
                &browser[part],
                &reduced_model[part],
            );
        }
        assert_same(
            &format!("{}, {} left out: aggregates", shape.name, shape.left_out),
            &without(&browser["aggregates"], &["total_count"]),
            &without(&reduced_model["aggregates"], &["total_count"]),
        );
        assert_eq!(
            differing_rows(&browser["factor_rows"]),
            differing_rows(&reduced_model["factor_rows"]),
            "{}, {} left out: matrix rows that differ among the counted runs",
            shape.name,
            shape.left_out
        );
        for count in ["confounder_count", "measurement_tolerance_count"] {
            assert_same(
                &format!("{}, {} left out: {count}", shape.name, shape.left_out),
                &browser[count],
                &reduced_model[count],
            );
        }
    }
}

/// What the shapes of the parity test show, so that the parity is checked on
/// the cases it is meant for: the sampler tails of 1 to 3 s are measurement
/// noise, the older driver is named once, the long tail is a confounder, and
/// the failed run is left out with its reason.
#[test]
fn parity_shapes_reach_the_verdicts_they_stand_for() {
    let shapes = parity_shapes();

    let clean = &shapes[0];
    let tmp = tempfile::tempdir().expect("tmpdir");
    write_sweep(tmp.path(), &clean.runs);
    let model = model_of(&render_comparison(tmp.path(), &clean.runs, "clean"));
    assert_eq!(model["confounder_count"], 0);
    let tail = model["factor_rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["path"] == "unobserved_tail_s")
        .expect("tail row");
    assert_eq!(tail["role"], "measurement_quality");
    assert_eq!(tail["differs_among_included"], true);
    let headline = model["verdict"]["headline"].as_str().unwrap();
    assert!(
        headline.starts_with("TP_SIZE=2 lowers wall time by ")
            && headline.ends_with("; 3 runs per level)."),
        "{headline}"
    );

    let pair = &shapes[1];
    let tmp = tempfile::tempdir().expect("tmpdir");
    write_sweep(tmp.path(), &pair.runs);
    let model = model_of(&render_comparison(tmp.path(), &pair.runs, "pair"));
    let confounders: Vec<&str> = model["confounders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["path"].as_str().unwrap())
        .collect();
    assert_eq!(confounders, ["host.gpu_driver"]);
    let headline = model["verdict"]["headline"].as_str().unwrap();
    assert!(
        headline.contains(", but the GPU driver also differs between the two groups, "),
        "{headline}"
    );
    assert_eq!(model["verdict"]["reasons"].as_array().unwrap().len(), 1);

    let unbalanced = &shapes[2];
    let tmp = tempfile::tempdir().expect("tmpdir");
    write_sweep(tmp.path(), &unbalanced.runs);
    let model = model_of(&render_comparison(
        tmp.path(),
        &unbalanced.runs,
        "unbalanced",
    ));
    let failed = model["run_inclusions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["job_id"] == "63008")
        .expect("failed run");
    assert_eq!(failed["included_by_default"], false);
    assert_eq!(
        failed["exclusion_reasons"],
        json!(["job did not complete (FAILED)"])
    );
    let wall = model["contrasts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["metric"] == "wall_seconds")
        .expect("wall time contrast");
    assert_eq!(
        (wall["n_base"].as_u64(), wall["n_treat"].as_u64()),
        (Some(4), Some(3))
    );
    assert_eq!(wall["interval_kind"], "welch_ci95");
    let headline = model["verdict"]["headline"].as_str().unwrap();
    assert!(
        headline.contains(", but the unobserved tail also differs between the two groups, "),
        "{headline}"
    );

    let both = &shapes[3];
    let tmp = tempfile::tempdir().expect("tmpdir");
    write_sweep(tmp.path(), &both.runs);
    let model = model_of(&render_comparison(tmp.path(), &both.runs, "both"));
    let headline = model["verdict"]["headline"].as_str().unwrap();
    assert!(
        headline.contains(
            ", but the GPU driver and the unobserved tail also differ between the two groups, "
        ),
        "{headline}"
    );
    assert_eq!(model["verdict"]["reasons"].as_array().unwrap().len(), 2);
}

/// The reference of every contrast is the lowest TP_SIZE with a counted run,
/// whatever the order of the jobs and however many runs each level has, so
/// leaving out a run of the reference level does not turn the comparison
/// around. Each run's trace ends where the run ended, and a level mean spans
/// only the time every counted run of the level has a sample. The page and
/// `hpc-compose diff` agree on all of it.
#[test]
fn reference_level_stays_the_lowest_and_traces_end_with_their_runs_on_page_and_in_rust() {
    let test_name = "report_comparison::reference_level_stays_the_lowest_and_traces_end_with_their_runs_on_page_and_in_rust";
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = [
        SweepRun::new("65001", "2", 450, 0, 65, 262),
        SweepRun::new("65002", "2", 460, 0, 66, 258),
        SweepRun::new("65003", "2", 455, 0, 64, 266),
        SweepRun::new("65004", "1", 600, 0, 41, 200),
        SweepRun::new("65005", "1", 610, 0, 42, 204),
        SweepRun::new("65006", "1", 550, 0, 40, 198),
    ];
    write_sweep(proj, &runs);
    let page = render_comparison(proj, &runs, "all");
    let model = model_of(&page);
    let remaining: Vec<SweepRun> = runs
        .iter()
        .copied()
        .filter(|r| r.job_id != "65004")
        .collect();
    let reduced_model = model_of(&render_comparison(proj, &remaining, "reduced"));
    for (what, m) in [("default", &model), ("65004 left out", &reduced_model)] {
        for contrast in m["contrasts"].as_array().unwrap() {
            assert_eq!(
                (&contrast["baseline_level"], &contrast["treatment_level"]),
                (&json!("1"), &json!("2")),
                "{what}: {contrast}"
            );
        }
        let headline = m["verdict"]["headline"].as_str().unwrap();
        assert!(
            headline.contains("TP_SIZE=2") && !headline.contains("TP_SIZE=1 lowers"),
            "{what}: {headline}"
        );
    }

    // Traces end with their runs; a level mean ends with its shortest run.
    let overlay = &model["overlay"];
    let grid: Vec<f64> = overlay["grid_rel_s"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t.as_f64().unwrap())
        .collect();
    let last_sample = |series: &Value| -> f64 {
        let values = series.as_array().unwrap();
        let at = values.iter().rposition(|v| !v.is_null()).expect("a sample");
        grid[at]
    };
    for (trace, run) in overlay["runs"].as_array().unwrap().iter().zip(&runs) {
        let end = last_sample(&trace["gpu_util_pct"]);
        assert!(
            end <= run.wall_s as f64 && end + 10.0 > run.wall_s as f64,
            "{} ends at {end} s of {} s",
            run.job_id,
            run.wall_s
        );
    }
    for (level, shortest) in [("1", 550.0), ("2", 450.0)] {
        let mean = overlay["group_means"]
            .as_array()
            .unwrap()
            .iter()
            .find(|g| g["factor_level"] == level)
            .expect("level mean");
        let end = last_sample(&mean["gpu_util_pct"]);
        assert!(
            end <= shortest && end + 10.0 > shortest,
            "TP_SIZE={level} mean ends at {end} s"
        );
    }

    let script = format!(
        "const model = {model};\n\
         const counted = model.run_inclusions.map(r => r.included_by_default === true);\n\
         const reduced = counted.slice();\n\
         reduced[3] = false;\n\
         const reducedOverlay = globalThis.__hpcAlignOverlay(model, model.overlay.anchor_label, reduced);\n\
         console.log(JSON.stringify({{\n\
           default_overlay: globalThis.__hpcAlignOverlay(model, model.overlay.anchor_label, counted),\n\
           reduced_analysis: globalThis.__hpcAnalyzeComparison(model, reduced),\n\
           reduced_grid: reducedOverlay.grid_rel_s,\n\
           reduced_means: reducedOverlay.group_means\n\
         }}));"
    );
    let Some(js) = run_in_node(
        test_name,
        proj,
        "reference",
        tag_body(&page, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert_same("default overlay", &js["default_overlay"], overlay);
    for part in ["verdict", "contrasts"] {
        assert_same(
            &format!("65004 left out: {part}"),
            &js["reduced_analysis"][part],
            &reduced_model[part],
        );
    }
    assert_same(
        "65004 left out: overlay grid",
        &js["reduced_grid"],
        &reduced_model["overlay"]["grid_rel_s"],
    );
    assert_same(
        "65004 left out: level means",
        &js["reduced_means"],
        &reduced_model["overlay"]["group_means"],
    );
}

/// A `--factor` that cannot split the runs is named with the reason, on the
/// page as in `hpc-compose diff`, and never as "no factor selected".
#[test]
fn a_factor_one_run_does_not_set_is_named_with_the_reason_on_page_and_in_rust() {
    let test_name = "report_comparison::a_factor_one_run_does_not_set_is_named_with_the_reason_on_page_and_in_rust";
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = [
        SweepRun::new("66001", "1", 600, 0, 41, 200),
        SweepRun::new("66002", "1", 605, 0, 42, 204),
        SweepRun::new("66003", "", 610, 0, 40, 198),
    ];
    write_sweep(proj, &runs);
    let page = render_comparison(proj, &runs, "missing");
    let model = model_of(&page);
    assert_eq!(model["verdict"]["id"], "no_factor");
    assert_eq!(
        model["verdict"]["headline"],
        "The runs are described but not compared: --factor services.app.environment.TP_SIZE \
         is not set in job 66003 and has one value in the other runs."
    );
    assert_eq!(
        model["verdict"]["detail"],
        "The one setting that differs is services.app.environment."
    );
    assert_eq!(
        model["rejected_factor"],
        json!({
            "path": FACTOR,
            "reason": "is not set in job 66003 and has one value in the other runs"
        })
    );

    let script = format!(
        "const model = {model};\n\
         const counted = model.run_inclusions.map(r => r.included_by_default === true);\n\
         console.log(JSON.stringify(globalThis.__hpcAnalyzeComparison(model, counted).verdict));"
    );
    let Some(js) = run_in_node(
        test_name,
        proj,
        "missing",
        tag_body(&page, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert_same("verdict", &js, &model["verdict"]);
}

/// The per-run panels write a duration the way the page writes durations,
/// draw long durations and GPU times in minutes or hours, and mark two values
/// that only round to the same text as approximate, never as equal.
#[test]
fn dot_panel_labels_write_durations_and_never_call_two_different_values_equal() {
    let test_name = "report_comparison::dot_panel_labels_write_durations_and_never_call_two_different_values_equal";
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = short_sweep();
    write_sweep(proj, &runs);
    let page = render_comparison(proj, &runs, "labels");
    let script = "const label = globalThis.__hpcSummaryText;\n\
         const dur = globalThis.__hpcFormatDuration;\n\
         const one = v => v.toFixed(1);\n\
         const scale = globalThis.__hpcAxisScale;\n\
         console.log(JSON.stringify({\n\
           ci: label({ kind: 'ci95', mean: 1456.33, hw: 107.4, lo: 1348.93, hi: 1563.73 }, dur),\n\
           range: label({ kind: 'range', mean: 1059.5, lo: 1051, hi: 1068 }, dur),\n\
           equal: label({ kind: 'range', mean: 159, lo: 159, hi: 159 }, dur),\n\
           rounded: label({ kind: 'range', mean: 42.0, lo: 41.97, hi: 42.02 }, one),\n\
           bound: label({ kind: 'range', mean: 134.8, lo: 118.02, hi: 151.53, lowerBound: true }, one),\n\
           scales: [scale('duration', 300), scale('duration', 1600), scale('gpu_time', 1800), scale('gpu_time', 9000)]\n\
         }));";
    let Some(js) = run_in_node(
        test_name,
        proj,
        "labels",
        tag_body(&page, "hpc-report-app"),
        script,
    ) else {
        return;
    };
    assert_eq!(js["ci"], "24m 16s ± 1m 47s");
    assert_eq!(js["range"], "17m 31s – 17m 48s");
    assert_eq!(js["equal"], "2m 39s (both)");
    assert_eq!(js["rounded"], "≈ 42.0 (both)");
    assert_eq!(js["bound"], "≥ 118.0–151.5");
    assert_eq!(
        js["scales"],
        json!([
            { "div": 1, "unit": "s" },
            { "div": 60, "unit": "min" },
            { "div": 60, "unit": "GPU-min" },
            { "div": 3600, "unit": "GPU-h" }
        ])
    );
}

/// A run without the moment the telemetry is aligned at is named with the
/// reason, never dropped without a word: a service that never reported
/// ready, a run without any readiness, or a run without the phase.
#[test]
fn a_run_without_the_alignment_moment_is_named_with_the_reason() {
    let test_name =
        "report_comparison::a_run_without_the_alignment_moment_is_named_with_the_reason";
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = short_sweep();
    write_sweep(proj, &runs);
    let page = render_comparison(proj, &runs, "anchor");
    let script = "const why = globalThis.__hpcAnchorMissingReason;\n\
         const lane = (service, probe, ready) => ({ service, readiness_probe: probe, ready_rel_s: ready });\n\
         const stuck = { service_lanes: [lane('inference', true, null), lane('inference', true, null), lane('proxy', true, 4), lane('bench', false, null)] };\n\
         console.log(JSON.stringify([\n\
           why(stuck, 'all_services_ready'),\n\
           why({ service_lanes: [] }, 'all_services_ready'),\n\
           why({ phase_bands: [] }, 'phase:active_run')\n\
         ]));";
    let Some(js) = run_in_node(
        test_name,
        proj,
        "anchor",
        tag_body(&page, "hpc-report-app"),
        script,
    ) else {
        return;
    };
    assert_eq!(
        js,
        json!([
            "inference never reported ready",
            "no service reported ready",
            "no active_run phase"
        ])
    );
}

/// The command of a comparison as the page states it.
fn cli_command_of(page: &str) -> String {
    let payload: Value = serde_json::from_str(tag_body(page, "hpc-report-data")).expect("payload");
    payload["cli_command"]
        .as_str()
        .unwrap_or_default()
        .to_string()
}

fn short_sweep() -> Vec<SweepRun> {
    vec![
        SweepRun::new("64001", "1", 603, 3, 41, 200),
        SweepRun::new("64002", "2", 452, 2, 65, 262),
        SweepRun::new("64003", "1", 611, 1, 42, 205),
    ]
}

#[test]
fn live_comparison_renders_byte_identically_twice_and_names_no_staging_or_project_path() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = short_sweep();
    write_sweep(proj, &runs);
    let jobs = job_list(&runs);

    // Two processes, each staging its own throwaway export of the runs.
    let mut pages = Vec::new();
    let mut figures = Vec::new();
    for name in ["first", "second"] {
        let html = proj.join(format!("{name}.html"));
        let svg = proj.join(format!("{name}.svg"));
        let out = run_cli(
            proj,
            &[
                "diff",
                "--jobs",
                &jobs,
                "--factor",
                FACTOR,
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
        "live comparison HTML differs between two renders"
    );
    assert!(
        figures[0] == figures[1],
        "live comparison SVG differs between two renders"
    );

    let canonical = fs::canonicalize(proj).expect("canonical project");
    for text in [&pages[0], &figures[0]] {
        assert!(
            !text.contains("hpc-compose-report-"),
            "staging directory name leaked"
        );
        for spelling in [proj.to_str().unwrap(), canonical.to_str().unwrap()] {
            assert!(!text.contains(spelling), "the report names {spelling}");
        }
    }
    let model = model_of(&pages[0]);
    assert_eq!(model["live"], true);
    for run in model["diff_matrix_output"]["runs"].as_array().unwrap() {
        assert_eq!(run["compose_file"], "<archive-root>/compose.yaml");
    }
    // A live report's commands reach the tracked jobs, not an archive.
    let command = cli_command_of(&pages[0]);
    assert!(
        command.starts_with(&format!("hpc-compose diff --jobs {jobs} ")),
        "{command}"
    );
    assert!(!command.contains("--archive-root"), "{command}");
    assert!(command.contains(&format!("--factor {FACTOR}")), "{command}");
}

#[test]
fn comparison_of_an_exported_bundle_renders_the_same_bytes_wherever_the_bundle_sits() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path().join("project");
    fs::create_dir_all(&proj).expect("project dir");
    let runs = short_sweep();
    let compose = write_sweep(&proj, &runs);
    let jobs = job_list(&runs);

    // One bundle of the three runs, exported once, then unpacked in two
    // unrelated places.
    let bundle = tmp.path().join("exported");
    let out = run_cli(
        &proj,
        &[
            "jobs",
            "export",
            "--offline",
            "-f",
            compose.to_str().unwrap(),
            "--jobs",
            &jobs,
            "--out",
            bundle.to_str().unwrap(),
        ],
    );
    assert_success(&out);
    let places = [
        tmp.path().join("first-place/sweep-archive"),
        tmp.path().join("elsewhere/nested/copy-of-the-sweep"),
    ];
    let mut pages = Vec::new();
    let mut figures = Vec::new();
    for (index, place) in places.iter().enumerate() {
        copy_tree(&bundle, place);
        let html = tmp.path().join(format!("replay-{index}.html"));
        let svg = tmp.path().join(format!("replay-{index}.svg"));
        let out = run_cli(
            place.parent().unwrap(),
            &[
                "--offline",
                "diff",
                "--jobs",
                &jobs,
                "--archive-root",
                place.to_str().unwrap(),
                "--factor",
                FACTOR,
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
        "comparison HTML differs between two places"
    );
    assert!(
        figures[0] == figures[1],
        "comparison SVG differs between two places"
    );
    for place in &places {
        let canonical = fs::canonicalize(place).expect("canonical place");
        for spelling in [
            place.to_str().unwrap(),
            canonical.to_str().unwrap(),
            place.file_name().unwrap().to_str().unwrap(),
            tmp.path().file_name().unwrap().to_str().unwrap(),
        ] {
            assert!(!pages[0].contains(spelling), "HTML names {spelling}");
            assert!(!figures[0].contains(spelling), "SVG names {spelling}");
        }
    }
    let model = model_of(&pages[0]);
    assert_eq!(model["live"], false);
    assert_eq!(model["archive_label"], "<archive-root>");
    for run in model["diff_matrix_output"]["runs"].as_array().unwrap() {
        assert_eq!(run["compose_file"], "<archive-root>/compose.yaml");
    }
    // An absolute directory is named by the placeholder in every command,
    // which the page explains once.
    let command = cli_command_of(&pages[0]);
    assert!(
        command.starts_with(&format!(
            "hpc-compose diff --archive-root '<archive-root>' --jobs {jobs} "
        )),
        "{command}"
    );
    assert!(
        figures[0].contains("--archive-root &#39;&lt;archive-root&gt;&#39;")
            || figures[0].contains("--archive-root '&lt;archive-root&gt;'"),
        "the figure states the same command"
    );

    // A relative directory is named as typed, so the command runs as copied
    // from the directory the report was rendered in.
    let work = places[0].parent().unwrap();
    let html = tmp.path().join("relative.html");
    let out = run_cli(
        work,
        &[
            "--offline",
            "diff",
            "--jobs",
            &jobs,
            "--archive-root",
            "sweep-archive",
            "--factor",
            FACTOR,
            "--html",
            html.to_str().unwrap(),
        ],
    );
    assert_success(&out);
    let page = fs::read_to_string(&html).expect("relative html");
    assert_eq!(model_of(&page)["archive_label"], "sweep-archive");
    let command = cli_command_of(&page);
    assert!(
        command.starts_with(&format!(
            "hpc-compose diff --archive-root sweep-archive --jobs {jobs} "
        )),
        "{command}"
    );
    let json_command = format!(
        "{} --format json",
        &command[..command
            .find(" --html ")
            .expect("the command names its output")]
    );
    let words: Vec<&str> = json_command.split(' ').collect();
    let rerun = run_cli(work, &words[1..]);
    assert!(
        rerun.status.success(),
        "`{json_command}` does not run as copied: {}",
        String::from_utf8_lossy(&rerun.stderr)
    );
}

/// Regression test: passing duplicate job IDs (such as
/// `--jobs A,A,A,B,B,B`) is rejected before loading records or writing a
/// report, for both archive replays and live comparisons.
#[test]
fn duplicate_job_ids_are_rejected_for_archive_and_live_comparisons() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = [
        SweepRun::new("64001", "1", 600, 0, 50, 200),
        SweepRun::new("64002", "2", 450, 0, 65, 250),
    ];
    write_sweep(proj, &runs);

    let archive_html = proj.join("dup-archive.html");
    let archive_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "64001,64001,64001,64002,64002,64002",
            "--archive-root",
            proj.to_str().unwrap(),
            "--html",
            archive_html.to_str().unwrap(),
        ],
    );
    assert!(
        !archive_out.status.success(),
        "duplicate archive --jobs must fail"
    );
    let archive_err = String::from_utf8_lossy(&archive_out.stderr);
    assert!(
        archive_err.contains("duplicate job IDs: 64001, 64002"),
        "{archive_err}"
    );
    assert!(
        !archive_html.exists(),
        "no report should be written on error"
    );

    let live_html = proj.join("dup-live.html");
    let live_out = run_cli(
        proj,
        &[
            "diff",
            "--jobs",
            "64001,64001,64002,64002",
            "--html",
            live_html.to_str().unwrap(),
        ],
    );
    assert!(
        !live_out.status.success(),
        "duplicate live --jobs must fail"
    );
    let live_err = String::from_utf8_lossy(&live_out.stderr);
    assert!(
        live_err.contains("duplicate job IDs: 64001, 64002"),
        "{live_err}"
    );
    assert!(!live_html.exists(), "no report should be written on error");
}

/// Regression test for pairwise confounders, lower-bound energy, and overlay anchor handling:
/// 1. In a 3-level comparison where only level 3 uses an older GPU driver, the
///    baseline-vs-first-treatment pair `(1, 2)` is NOT falsely confounded by
///    level 3's driver.
/// 2. When level 2 has lower-bound energy telemetry (10 s tail within
///    measurement tolerance) and level 1 is complete, per-level
///    `base_lower_bound`/`treat_lower_bound` flags are preserved and the
///    verdict restricts prose to observed energy rather than declaring
///    `"lowers GPU energy"`.
/// 3. The browser JS (`analyzeComparison` and `alignOverlay`) matches Rust
///    member-for-member and lists runs missing a phase anchor instead of
///    silently aligning them to job start.
#[test]
fn page_and_rust_agree_on_three_level_confounders_lower_bound_energy_and_missing_overlay_anchor() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = vec![
        // Baseline TP_SIZE=1: complete telemetry, ~50 Wh, identical 600 s wall time.
        SweepRun::new("65001", "1", 600, 0, 50, 300),
        SweepRun::new("65002", "1", 600, 0, 50, 305),
        SweepRun::new("65003", "1", 600, 0, 50, 295),
        // First treatment TP_SIZE=2: 10 s tail (> 5 s jitter -> lower_bound,
        // <= 2*5 s -> within measurement tolerance), ~29.5 Wh, same driver.
        SweepRun::new("65004", "2", 600, 10, 50, 180),
        SweepRun::new("65005", "2", 600, 10, 50, 185),
        SweepRun::new("65006", "2", 600, 10, 50, 175),
        // Third level TP_SIZE=3: older driver (confounder isolated to level 3).
        SweepRun::new("65007", "3", 600, 0, 50, 150).with_driver(OLD_DRIVER),
        SweepRun::new("65008", "3", 600, 0, 50, 152).with_driver(OLD_DRIVER),
        SweepRun::new("65009", "3", 600, 0, 50, 148).with_driver(OLD_DRIVER),
    ];
    write_sweep(proj, &runs);
    let page = render_comparison(proj, &runs, "three-level-lb");
    let model = model_of(&page);

    assert_eq!(model["confounder_count"], 1);
    assert_eq!(
        model["verdict"]["id"], "significant",
        "{}",
        model["verdict"]
    );
    let headline = model["verdict"]["headline"].as_str().unwrap();
    assert!(
        headline.contains("Observed GPU energy is")
            && headline.contains("lower-bound telemetry, so total GPU energy cannot be ordered"),
        "{headline}"
    );
    assert!(
        !headline.contains("lowers GPU energy"),
        "must not claim total energy is lower under lower-bound telemetry: {headline}"
    );
    let energy_12 = model["contrasts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["metric"] == "gpu_energy_wh" && c["treatment_level"] == "2")
        .expect("energy contrast (1 vs 2)");
    assert_eq!(energy_12["confounded"], false);
    assert_eq!(energy_12["lower_bound"], true);
    assert_eq!(energy_12["base_lower_bound"], false);
    assert_eq!(energy_12["treat_lower_bound"], true);
    let energy_13 = model["contrasts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["metric"] == "gpu_energy_wh" && c["treatment_level"] == "3")
        .expect("energy contrast (1 vs 3)");
    assert_eq!(energy_13["confounded"], true);

    let script = format!(
        "const model = {model};\n\
         const counted = model.run_inclusions.map(r => r.included_by_default === true);\n\
         console.log(JSON.stringify({{\n\
           analysis: globalThis.__hpcAnalyzeComparison(model, counted),\n\
           missingAnchorOverlay: globalThis.__hpcAlignOverlay(model, 'phase:does_not_exist', counted)\n\
         }}));"
    );
    let Some(js) = run_in_node(
        "report_comparison::page_and_rust_agree_on_three_level_confounders_lower_bound_energy_and_missing_overlay_anchor",
        proj,
        "three-level-lb",
        tag_body(&page, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    for part in ["verdict", "contrasts", "confounders", "aggregates"] {
        assert_same(
            &format!("three-level lower-bound: {part}"),
            &js["analysis"][part],
            &model[part],
        );
    }
    assert_eq!(js["missingAnchorOverlay"]["runs"], json!([]));
    assert_eq!(
        js["missingAnchorOverlay"]["missing_anchor_job_ids"]
            .as_array()
            .unwrap()
            .len(),
        9
    );
}

#[test]
fn undersampled_30s_runs_block_energy_comparison_with_js_parity_and_allow_bursty_5s_runs() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: fidelity\nservices:\n  app:\n    image: busybox\n",
    );

    let write_fidelity_run = |job_id: &str,
                              tp_size: &str,
                              interval: u64,
                              wall_s: u64,
                              bursty: bool,
                              power_w: u32| {
        let mut gpu = String::new();
        let mut coverage = String::new();
        for (idx, step) in (0..=wall_s).step_by(interval as usize).enumerate() {
            let at = utc_iso(T0 + step);
            let util = if bursty {
                if idx % 2 == 0 { 95 } else { 5 }
            } else {
                40
            };
            let sample = json!({
                "sampled_at": at, "node": "node-a", "index": "0", "uuid": "GPU-0",
                "utilization_gpu": util.to_string(), "memory_used_mib": "4096",
                "memory_total_mib": "24564", "power_draw_w": format!("{power_w}.0"),
                "power_limit_w": "450.0"
            });
            gpu.push_str(&format!("{sample}\n"));
            let tick = json!({
                "sampled_at": at, "ts": T0 + step, "collector": "gpu", "scope": "allocation",
                "expected_nodes": 1, "observed_nodes": 1, "degraded": false
            });
            coverage.push_str(&format!("{tick}\n"));
        }
        let config = format!(
            "name: fidelity\nservices:\n  app:\n    image: busybox\n    environment:\n      TP_SIZE: \"{tp_size}\"\n"
        );
        write_tracked_job_files(
            proj,
            &compose,
            &TrackedJobFiles {
                job_id,
                started_at: T0,
                finished_at: T0 + wall_s,
                completed: true,
                config_snapshot_yaml: &config,
                gpu_jsonl: &gpu,
                coverage_jsonl: &coverage,
                sampler_meta: Some(json!({
                    "interval_seconds": interval,
                    "collectors": [{
                        "name": "gpu", "enabled": true, "available": true,
                        "coverage": {
                            "scope": "allocation", "expected_nodes": 1, "observed_nodes": 1,
                            "degraded": false, "notes": []
                        }
                    }]
                })),
                host: Some(json!({
                    "schema_version": 1,
                    "captured_at_unix": T0,
                    "nodelist": "node-a",
                    "node_count": 1,
                    "primary_node": "node-a",
                    "kernel": "6.8.0",
                    "arch": "x86_64",
                    "slurm_version": "25.11.2",
                    "runtime_backend": "pyxis",
                    "runtime_version": "enroot 4.2.0",
                    "gpus": [{
                        "vendor": "nvidia", "name": "NVIDIA GeForce RTX 4090",
                        "driver_version": DRIVER, "memory_total_mib": 24564
                    }]
                })),
            },
        );
    };

    // 1. Two 30s runs with 6 samples each (0, 30, 60, 90, 120, 150 -> 6 samples).
    write_fidelity_run("70178", "1", 30, 150, false, 180);
    write_fidelity_run("70180", "2", 30, 150, false, 260);

    // 2. Two bursty 5s runs with 27 samples each (0..=130 step 5 -> 27 samples,
    //    alternating 95% / 5% -> rapid_burst_aliasing = true, too_few_samples = false).
    write_fidelity_run("70175", "1", 5, 130, true, 180);
    write_fidelity_run("70182", "2", 5, 130, true, 260);

    // `stats --summary --format json` exposes `sampling_adequacy` additively.
    let stats_30s = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            "70178",
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&stats_30s);
    let stats_30s_json: Value = serde_json::from_str(&stdout_text(&stats_30s)).expect("stats json");
    assert_eq!(stats_30s_json["schema_version"], 1);
    assert_eq!(stats_30s_json["sampling_adequacy"]["tier"], "coarse");
    assert_eq!(stats_30s_json["sampling_adequacy"]["sample_count"], 6);
    assert_eq!(stats_30s_json["sampling_adequacy"]["interval_seconds"], 30);
    assert_eq!(stats_30s_json["sampling_adequacy"]["too_few_samples"], true);
    assert_eq!(
        stats_30s_json["sampling_adequacy"]["rapid_burst_aliasing"],
        false
    );
    assert!(
        stats_30s_json["sampling_adequacy"]["warning"]
            .as_str()
            .is_some_and(|w| w.contains("Only 6 samples"))
    );

    let stats_5s = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            "70175",
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&stats_5s);
    let stats_5s_json: Value = serde_json::from_str(&stdout_text(&stats_5s)).expect("stats json");
    assert_eq!(stats_5s_json["sampling_adequacy"]["tier"], "coarse");
    assert_eq!(stats_5s_json["sampling_adequacy"]["sample_count"], 27);
    assert_eq!(stats_5s_json["sampling_adequacy"]["interval_seconds"], 5);
    assert_eq!(stats_5s_json["sampling_adequacy"]["too_few_samples"], false);
    assert_eq!(
        stats_5s_json["sampling_adequacy"]["rapid_burst_aliasing"],
        true
    );

    // Pairwise `diff` JSON blocks energy/util/idle on 30s 6-sample runs while keeping wall_seconds.
    let diff_30s = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--archive-root",
            proj.to_str().unwrap(),
            "70178",
            "70180",
            "--format",
            "json",
        ],
    );
    assert_success(&diff_30s);
    let diff_30s_json: Value = serde_json::from_str(&stdout_text(&diff_30s)).expect("diff json");
    let expected_reason =
        "too few telemetry samples (6 samples, every 30s): energy and idle time are not comparable";
    assert!(
        diff_30s_json["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n.as_str() == Some(expected_reason)),
        "expected undersampled note: {}",
        diff_30s_json["notes"]
    );
    let metric_of = |doc: &Value, id: &str| {
        doc["metric_changes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["metric"] == id)
            .cloned()
            .unwrap_or_else(|| panic!("missing metric {id}"))
    };
    assert_eq!(
        metric_of(&diff_30s_json, "wall_seconds")["delta"],
        json!(0.0)
    );
    assert!(metric_of(&diff_30s_json, "wall_seconds")["not_comparable_reason"].is_null());
    for blocked in ["gpu_energy_wh", "gpu_util_mean_pct", "idle_gpu_seconds"] {
        let m = metric_of(&diff_30s_json, blocked);
        assert!(
            m["delta"].is_null(),
            "{blocked} delta must be withheld: {m}"
        );
        assert_eq!(m["not_comparable_reason"], expected_reason);
    }

    // Matrix `diff --jobs --format json` also surfaces the undersampled note.
    let matrix_30s = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--archive-root",
            proj.to_str().unwrap(),
            "--jobs",
            "70178,70180",
            "--format",
            "json",
        ],
    );
    assert_success(&matrix_30s);
    let matrix_30s_json: Value =
        serde_json::from_str(&stdout_text(&matrix_30s)).expect("matrix json");
    assert!(
        matrix_30s_json["notes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n.as_str() == Some(expected_reason)),
        "matrix notes missing undersampled warning: {}",
        matrix_30s_json["notes"]
    );

    // HTML comparison for 30s runs blocks sampling-sensitive metrics in both Rust and JS.
    let html_30s_path = proj.join("coarse-30s.html");
    let out_30s = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "70178,70180",
            "--archive-root",
            proj.to_str().unwrap(),
            "--factor",
            FACTOR,
            "--html",
            html_30s_path.to_str().unwrap(),
        ],
    );
    assert_success(&out_30s);
    let page_30s = fs::read_to_string(&html_30s_path).expect("30s html");
    let model_30s = model_of(&page_30s);
    assert_eq!(model_30s["sampling_interval_warning"], expected_reason);
    assert_eq!(model_30s["tolerances"]["min_comparable_samples"], 11);
    assert_eq!(
        model_30s["tolerances"]["max_comparable_interval_wall_ratio"],
        0.15
    );
    assert!(
        model_30s["contrasts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["metric"] == "wall_seconds")
    );
    for withheld in ["gpu_energy_wh", "gpu_util_mean_pct", "idle_gpu_seconds"] {
        assert!(
            !model_30s["contrasts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["metric"] == withheld),
            "30s comparison must withhold {withheld} contrast"
        );
        for group_label in ["all included runs", "factor=1", "factor=2"] {
            let agg = model_30s["aggregates"]
                .as_array()
                .unwrap()
                .iter()
                .find(|a| a["metric"] == withheld && a["group_label"] == group_label)
                .unwrap_or_else(|| panic!("missing {withheld} / {group_label}"));
            assert_eq!(agg["comparable"], false);
            assert_eq!(agg["summary_kind"], "not_comparable");
            assert_eq!(agg["not_comparable_reason"], expected_reason);
        }
    }

    // HTML comparison for bursty 5s 27-sample runs allows energy/util/idle in both Rust and JS.
    let html_5s_path = proj.join("bursty-5s.html");
    let out_5s = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "70175,70182",
            "--archive-root",
            proj.to_str().unwrap(),
            "--factor",
            FACTOR,
            "--html",
            html_5s_path.to_str().unwrap(),
        ],
    );
    assert_success(&out_5s);
    let page_5s = fs::read_to_string(&html_5s_path).expect("5s html");
    let model_5s = model_of(&page_5s);
    assert!(model_5s["sampling_interval_warning"].is_null());
    for metric in [
        "wall_seconds",
        "gpu_energy_wh",
        "gpu_util_mean_pct",
        "idle_gpu_seconds",
    ] {
        assert!(
            model_5s["contrasts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["metric"] == metric),
            "bursty 5s 27-sample comparison must allow {metric} contrast"
        );
    }

    // Node.js parity check for BOTH 30s blocked and 5s allowed comparison models.
    let script = format!(
        "const m30 = {model_30s};\n\
         const sel30 = m30.run_inclusions.map(r => r.included_by_default === true);\n\
         const a30 = globalThis.__hpcAnalyzeComparison(m30, sel30);\n\
         const diff30 = globalThis.__hpcAnalysisDifferences(m30, a30);\n\
         const m5 = {model_5s};\n\
         const sel5 = m5.run_inclusions.map(r => r.included_by_default === true);\n\
         const a5 = globalThis.__hpcAnalyzeComparison(m5, sel5);\n\
         const diff5 = globalThis.__hpcAnalysisDifferences(m5, a5);\n\
         console.log(JSON.stringify({{ diff30, diff5, warn30: a30.sampling_interval_warning, warn5: a5.sampling_interval_warning }}));"
    );
    let Some(js) = run_in_node(
        "report_comparison::undersampled_30s_runs_block_energy_comparison_with_js_parity_and_allow_bursty_5s_runs",
        proj,
        "undersampled-parity",
        tag_body(&page_30s, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert_eq!(js["diff30"], json!([]), "Rust vs JS mismatch on 30s runs");
    assert_eq!(js["diff5"], json!([]), "Rust vs JS mismatch on 5s runs");
    assert_eq!(js["warn30"], expected_reason);
    assert!(js["warn5"].is_null());
}

/// Short CPU-only / GPU-less runs must never emit false GPU-energy undersampling
/// warnings or "withheld" KPI tile labels in `diff`, `diff --jobs`, `diff --html`,
/// or browser JS (`ports.js`).
#[test]
fn short_cpu_only_runs_emit_no_false_gpu_undersampling_warning_or_withheld_tiles() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: cpu-sweep\nservices:\n  app:\n    image: busybox\n",
    );

    for (job_id, tp_size, wall_s) in [("71001", "1", 15_u64), ("71002", "2", 10_u64)] {
        let mut cpu = String::new();
        let mut coverage = String::new();
        for step in (0..=wall_s).step_by(5) {
            let at = utc_iso(T0 + step);
            cpu.push_str(&format!(
                "{}\n",
                json!({
                    "sampled_at": at, "node": "cpu-a", "cpu_util_pct": 55.0, "core_count": 8
                })
            ));
            coverage.push_str(&format!(
                "{}\n",
                json!({
                    "sampled_at": at, "ts": T0 + step, "collector": "cpu", "scope": "allocation",
                    "expected_nodes": 1, "observed_nodes": 1, "degraded": false
                })
            ));
        }
        let config = format!(
            "name: cpu-sweep\nservices:\n  app:\n    image: busybox\n    environment:\n      TP_SIZE: \"{tp_size}\"\n"
        );
        write_tracked_job_files(
            proj,
            &compose,
            &TrackedJobFiles {
                job_id,
                started_at: T0,
                finished_at: T0 + wall_s,
                completed: true,
                config_snapshot_yaml: &config,
                gpu_jsonl: "",
                coverage_jsonl: &coverage,
                sampler_meta: Some(json!({
                    "interval_seconds": 5,
                    "collectors": [{
                        "name": "cpu", "enabled": true, "available": true,
                        "coverage": {
                            "scope": "allocation", "expected_nodes": 1, "observed_nodes": 1,
                            "degraded": false, "notes": []
                        }
                    }]
                })),
                host: Some(json!({
                    "schema_version": 1,
                    "captured_at_unix": T0,
                    "nodelist": "cpu-a",
                    "node_count": 1,
                    "primary_node": "cpu-a",
                    "kernel": "6.8.0",
                    "arch": "x86_64",
                    "slurm_version": "25.11.2",
                    "gpus": []
                })),
            },
        );
        fs::write(
            proj.join(".hpc-compose")
                .join(job_id)
                .join("metrics/cpu.jsonl"),
            cpu,
        )
        .expect("cpu.jsonl");
    }

    let pair_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--archive-root",
            proj.to_str().unwrap(),
            "71001",
            "71002",
            "--format",
            "json",
        ],
    );
    assert_success(&pair_out);
    let pair_json: Value = serde_json::from_str(&stdout_text(&pair_out)).expect("pair json");
    assert!(
        !pair_json["notes"].as_array().unwrap().iter().any(|n| {
            let s = n.as_str().unwrap_or_default();
            s.contains("too few telemetry samples") || s.contains("different sampling")
        }),
        "CPU-only pairwise diff emitted false sampling note: {}",
        pair_json["notes"]
    );

    let matrix_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--archive-root",
            proj.to_str().unwrap(),
            "--jobs",
            "71001,71002",
            "--format",
            "json",
        ],
    );
    assert_success(&matrix_out);
    let matrix_json: Value = serde_json::from_str(&stdout_text(&matrix_out)).expect("matrix json");
    assert!(
        !matrix_json["notes"].as_array().unwrap().iter().any(|n| {
            let s = n.as_str().unwrap_or_default();
            s.contains("too few telemetry samples") || s.contains("different sampling")
        }),
        "CPU-only matrix diff emitted false sampling note: {}",
        matrix_json["notes"]
    );

    let html_path = proj.join("cpu-only.html");
    let html_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "71001,71002",
            "--archive-root",
            proj.to_str().unwrap(),
            "--factor",
            FACTOR,
            "--html",
            html_path.to_str().unwrap(),
        ],
    );
    assert_success(&html_out);
    let page = fs::read_to_string(&html_path).expect("cpu html");
    let model = model_of(&page);
    assert!(model["sampling_interval_warning"].is_null());
    assert!(
        !model["verdict"]["detail"]
            .as_str()
            .unwrap()
            .contains("were withheld")
    );

    let script = format!(
        "const model = {model};\n\
         const sel = model.run_inclusions.map(r => r.included_by_default === true);\n\
         const analysis = globalThis.__hpcAnalyzeComparison(model, sel);\n\
         const diffs = globalThis.__hpcAnalysisDifferences(model, analysis);\n\
         const energySpec = model.metric_specs.find(s => s.metric === 'gpu_energy_wh');\n\
         const utilSpec = model.metric_specs.find(s => s.metric === 'gpu_util_mean_pct');\n\
         const energyWithheld = globalThis.__hpcTileSamplingWithheldReason({{ spec: energySpec, runs: model.run_inclusions, selection: sel, baselineLevel: '1', treatmentLevel: '2', selectedFactor: model.selected_factor, tol: model.tolerances }});\n\
         const utilWithheld = globalThis.__hpcTileSamplingWithheldReason({{ spec: utilSpec, runs: model.run_inclusions, selection: sel, baselineLevel: '1', treatmentLevel: '2', selectedFactor: model.selected_factor, tol: model.tolerances }});\n\
         console.log(JSON.stringify({{ diffs, warn: analysis.sampling_interval_warning, energyWithheld, utilWithheld }}));"
    );
    let Some(js) = run_in_node(
        "report_comparison::short_cpu_only_runs_emit_no_false_gpu_undersampling_warning_or_withheld_tiles",
        proj,
        "cpu-only",
        tag_body(&page, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert_eq!(js["diffs"], json!([]));
    assert!(js["warn"].is_null());
    assert!(js["energyWithheld"].is_null());
    assert!(js["utilWithheld"].is_null());
}

/// In a 3-level comparison where only TP=4 is undersampled (TP=1: 31 samples,
/// TP=2: 25 samples, TP=4: 7 samples), the TP=2 vs TP=1 verdict and KPI tiles
/// are NOT contradicted by TP=4, while switching to TP=4 vs TP=1 withholds
/// GPU metrics with matching Rust/JS verdict context and tile labels.
#[test]
fn three_level_partial_undersampling_keeps_clean_pair_verdict_and_tiles_consistent_in_rust_and_js()
{
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = [
        // TP=1: wall 150s at 5s -> 31 samples.
        SweepRun::new("72001", "1", 150, 0, 55, 220),
        SweepRun::new("72002", "1", 155, 0, 56, 225),
        SweepRun::new("72003", "1", 145, 0, 54, 215),
        // TP=2: wall 120s at 5s -> 25 samples.
        SweepRun::new("72004", "2", 120, 0, 78, 280),
        SweepRun::new("72005", "2", 125, 0, 79, 285),
        SweepRun::new("72006", "2", 115, 0, 77, 275),
        // TP=4: wall 30s at 5s -> 7 samples (< 11 -> undersampled).
        SweepRun::new("72007", "4", 30, 0, 90, 320),
    ];
    write_sweep(proj, &runs);
    let page = render_comparison(proj, &runs, "partial-3level");
    let model = model_of(&page);

    let expected_global =
        "too few telemetry samples (7 samples, every 5s): energy and idle time are not comparable";
    assert_eq!(model["sampling_interval_warning"], expected_global);
    // Default verdict is TP=2 vs TP=1, which is fully sampled and significant.
    assert_eq!(model["verdict"]["id"], "significant");
    let detail_12 = model["verdict"]["detail"].as_str().unwrap();
    assert!(
        !detail_12.contains("were withheld") && !detail_12.contains("7 samples"),
        "TP=2 vs TP=1 verdict must not be contradicted by TP=4: {detail_12}"
    );
    assert!(
        model["contrasts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["metric"] == "gpu_energy_wh" && c["treatment_level"] == "2")
    );
    assert!(
        !model["contrasts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["metric"] == "gpu_energy_wh" && c["treatment_level"] == "4")
    );

    let script = format!(
        "const model = {model};\n\
         const sel = model.run_inclusions.map(r => r.included_by_default === true);\n\
         const a12 = globalThis.__hpcAnalyzeComparison(model, sel);\n\
         const diffs = globalThis.__hpcAnalysisDifferences(model, a12);\n\
         const a14 = globalThis.__hpcAnalyzeComparison(model, sel, '4');\n\
         const energySpec = model.metric_specs.find(s => s.metric === 'gpu_energy_wh');\n\
         const tile12 = globalThis.__hpcTileSamplingWithheldReason({{ spec: energySpec, runs: model.run_inclusions, selection: sel, baselineLevel: '1', treatmentLevel: '2', selectedFactor: model.selected_factor, tol: model.tolerances }});\n\
         const tile14 = globalThis.__hpcTileSamplingWithheldReason({{ spec: energySpec, runs: model.run_inclusions, selection: sel, baselineLevel: '1', treatmentLevel: '4', selectedFactor: model.selected_factor, tol: model.tolerances }});\n\
         console.log(JSON.stringify({{ diffs, detail12: a12.verdict.detail, detail14: a14.verdict.detail, tile12, tile14 }}));"
    );
    let Some(js) = run_in_node(
        "report_comparison::three_level_partial_undersampling_keeps_clean_pair_verdict_and_tiles_consistent_in_rust_and_js",
        proj,
        "partial-3level",
        tag_body(&page, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert_eq!(js["diffs"], json!([]));
    assert!(!js["detail12"].as_str().unwrap().contains("were withheld"));
    assert!(
        js["detail14"]
            .as_str()
            .unwrap()
            .contains("Too few telemetry samples (7 samples, every 5s)")
            && js["detail14"].as_str().unwrap().contains("were withheld"),
        "TP=4 vs TP=1 verdict detail must report withheld GPU metrics: {}",
        js["detail14"]
    );
    assert!(js["tile12"].is_null());
    assert_eq!(js["tile14"], expected_global);
}

/// Verifies `ports.js` backward compatibility with legacy models and edge cases:
/// absent `sample_count`, absent sampling tolerance keys, `sample_count: 0` / `1`,
/// `wall_seconds: 0` / `null`, `sampler_interval_seconds: null`, ratio-only
/// blocking (`15` samples at `30s`/`180s`), mixed-interval precedence (`5s/27`
/// vs `30s/6`), 1 adequate vs 1 undersampled at the same interval,
/// `computePhaseDeltas` withholding, and exploratory checkbox toggling.
#[test]
fn ports_js_handles_sampling_backward_compatibility_edge_cases_phase_deltas_and_exploratory_toggling()
 {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let runs = short_sweep();
    write_sweep(proj, &runs);
    let page = render_comparison(proj, &runs, "js-edge-cases");
    let base_model = model_of(&page);

    let script = format!(
        r#"
        const base = {base_model};
        const specs = base.metric_specs;
        const verdictMetrics = base.verdict_metrics;
        function mkRun(id, tp, wall, ev, opts) {{
          const o = opts || {{}};
          return {{
            job_id: id,
            factor_value: tp,
            included_by_default: true,
            exclusion_reasons: [],
            coverage_ratio: 1.0,
            supports_allocation_conclusions: true,
            expected_nodes: 1,
            observed_nodes: 1,
            scheduler_state: "COMPLETED",
            gpu_energy_evidence: "complete",
            idle_gpu_evidence: "complete",
            gpu_energy_wh: o.noGpu ? null : (tp === "1" ? 10.0 : 14.0),
            gpu_util_mean_pct: o.noGpu ? null : (tp === "1" ? 50.0 : 75.0),
            idle_gpu_seconds: o.noGpu ? null : 5.0,
            wall_seconds: wall,
            time_to_ready_s: 1.0,
            peak_vram_gib: o.noGpu ? null : 12.0,
            evidence: Object.assign({{ telemetry_uptime_ratio: 1.0, collectors: [] }}, ev)
          }};
        }}
        function mkModel(inclusions, tol) {{
          return {{
            selected_factor: "services.app.environment.TP_SIZE",
            candidate_factors: ["services.app.environment.TP_SIZE"],
            metric_specs: specs,
            verdict_metrics: verdictMetrics,
            tolerances: tol === undefined ? base.tolerances : tol,
            factor_rows: [{{
              section: "config",
              path: "services.app.environment.TP_SIZE",
              label: "TP_SIZE",
              values: inclusions.map(r => r.factor_value)
            }}],
            run_inclusions: inclusions
          }};
        }}
        const run = (inclusions, tol, sel) => {{
          const m = mkModel(inclusions, tol);
          const s = sel || inclusions.map(() => true);
          return globalThis.__hpcAnalyzeComparison(m, s);
        }};

        // 1. Absent sample_count (legacy serialized report): adequate ratio -> comparable; coarse ratio -> withheld.
        const legacyOk = run([
          mkRun("a", "1", 600, {{ sampler_interval_seconds: 5, wall_seconds: 600 }}),
          mkRun("b", "2", 500, {{ sampler_interval_seconds: 5, wall_seconds: 500 }})
        ]);
        const legacyCoarse = run([
          mkRun("a", "1", 180, {{ sampler_interval_seconds: 30, wall_seconds: 180 }}),
          mkRun("b", "2", 180, {{ sampler_interval_seconds: 30, wall_seconds: 180 }})
        ]);

        // 2. Absent tolerances.min_comparable_samples / max_comparable_interval_wall_ratio.
        const oldTol = {{ min_runs_per_level_for_ci: 3, telemetry_uptime_spread: 0.05 }};
        const legacyTolBlocked = run([
          mkRun("a", "1", 150, {{ sampler_interval_seconds: 30, wall_seconds: 150, sample_count: 6 }}),
          mkRun("b", "2", 150, {{ sampler_interval_seconds: 30, wall_seconds: 150, sample_count: 6 }})
        ], oldTol);

        // 3. sample_count: 0 and sample_count: 1 (plural vs singular wording).
        const countZero = run([
          mkRun("a", "1", 600, {{ sampler_interval_seconds: 5, wall_seconds: 600, sample_count: 0 }}),
          mkRun("b", "2", 600, {{ sampler_interval_seconds: 5, wall_seconds: 600, sample_count: 25 }})
        ]);
        const countOne = run([
          mkRun("a", "1", 600, {{ sampler_interval_seconds: 5, wall_seconds: 600, sample_count: 1 }}),
          mkRun("b", "2", 600, {{ sampler_interval_seconds: 5, wall_seconds: 600, sample_count: 25 }})
        ]);

        // 4. wall_seconds: 0 and wall_seconds: null (with >= 11 samples -> no division by zero).
        const wallZero = run([
          mkRun("a", "1", 0, {{ sampler_interval_seconds: 5, wall_seconds: 0, sample_count: 20 }}),
          mkRun("b", "2", 0, {{ sampler_interval_seconds: 5, wall_seconds: null, sample_count: 20 }})
        ]);

        // 5. sampler_interval_seconds: null with sample_count < 11.
        const dtNull = run([
          mkRun("a", "1", 120, {{ sampler_interval_seconds: null, wall_seconds: 120, sample_count: 6 }}),
          mkRun("b", "2", 120, {{ sampler_interval_seconds: null, wall_seconds: 120, sample_count: 6 }})
        ]);

        // 6. Ratio-only blocking: 15 samples (>= 11) at 30s / 180s (ratio 0.1667 >= 0.15).
        const ratioOnly = run([
          mkRun("a", "1", 180, {{ sampler_interval_seconds: 30, wall_seconds: 180, sample_count: 15 }}),
          mkRun("b", "2", 180, {{ sampler_interval_seconds: 30, wall_seconds: 180, sample_count: 15 }})
        ]);

        // 7. Mixed-interval precedence (5s/27 vs 30s/6) & 1 adequate vs 1 undersampled at same interval.
        const mixedPrec = run([
          mkRun("a", "1", 135, {{ sampler_interval_seconds: 5, wall_seconds: 135, sample_count: 27 }}),
          mkRun("b", "2", 150, {{ sampler_interval_seconds: 30, wall_seconds: 150, sample_count: 6 }})
        ]);
        const oneUndersampled = run([
          mkRun("a", "1", 135, {{ sampler_interval_seconds: 5, wall_seconds: 135, sample_count: 27 }}),
          mkRun("b", "2", 25, {{ sampler_interval_seconds: 5, wall_seconds: 25, sample_count: 6 }})
        ]);

        // 8. computePhaseDeltas withholding + exploratory checkbox toggling.
        const toggleInclusions = [
          mkRun("t1", "1", 150, {{ sampler_interval_seconds: 5, wall_seconds: 150, sample_count: 31 }}),
          mkRun("t2", "1", 30, {{ sampler_interval_seconds: 5, wall_seconds: 30, sample_count: 6 }}),
          mkRun("t3", "2", 120, {{ sampler_interval_seconds: 5, wall_seconds: 120, sample_count: 25 }})
        ];
        const phaseRuns = [
          {{ phase_bands: [{{ track: "main", name: "active_run", start_unix: 100, duration_seconds: 140, gpu_energy_wh: 9.0 }}] }},
          {{ phase_bands: [{{ track: "main", name: "active_run", start_unix: 100, duration_seconds: 25, gpu_energy_wh: 2.0 }}] }},
          {{ phase_bands: [{{ track: "main", name: "active_run", start_unix: 100, duration_seconds: 110, gpu_energy_wh: 12.0 }}] }}
        ];
        const toggleAll = run(toggleInclusions, base.tolerances, [true, true, true]);
        const toggleClean = run(toggleInclusions, base.tolerances, [true, false, true]);
        const phaseBlocked = globalThis.__hpcComputePhaseDeltas(phaseRuns, toggleInclusions, [true, true, true], "services.app.environment.TP_SIZE", base.tolerances);
        const phaseClean = globalThis.__hpcComputePhaseDeltas(phaseRuns, toggleInclusions, [true, false, true], "services.app.environment.TP_SIZE", base.tolerances);

        console.log(JSON.stringify({{
          legacyOkWarn: legacyOk.sampling_interval_warning,
          legacyOkHasEnergy: legacyOk.contrasts.some(c => c.metric === "gpu_energy_wh"),
          legacyCoarseWarn: legacyCoarse.sampling_interval_warning,
          legacyTolBlockedWarn: legacyTolBlocked.sampling_interval_warning,
          countZeroWarn: countZero.sampling_interval_warning,
          countOneWarn: countOne.sampling_interval_warning,
          wallZeroWarn: wallZero.sampling_interval_warning,
          wallZeroHasEnergy: wallZero.contrasts.some(c => c.metric === "gpu_energy_wh"),
          dtNullWarn: dtNull.sampling_interval_warning,
          ratioOnlyWarn: ratioOnly.sampling_interval_warning,
          ratioOnlyHasEnergy: ratioOnly.contrasts.some(c => c.metric === "gpu_energy_wh"),
          mixedPrecWarn: mixedPrec.sampling_interval_warning,
          oneUndersampledWarn: oneUndersampled.sampling_interval_warning,
          toggleAllWarn: toggleAll.sampling_interval_warning,
          toggleAllHasEnergy: toggleAll.contrasts.some(c => c.metric === "gpu_energy_wh"),
          toggleCleanWarn: toggleClean.sampling_interval_warning,
          toggleCleanHasEnergy: toggleClean.contrasts.some(c => c.metric === "gpu_energy_wh"),
          phaseBlockedEnergy: phaseBlocked[0].energy_delta_wh,
          phaseBlockedDur: phaseBlocked[0].delta_s,
          phaseCleanEnergy: phaseClean[0].energy_delta_wh,
          phaseCleanDur: phaseClean[0].delta_s
        }}));
        "#
    );
    let Some(js) = run_in_node(
        "report_comparison::ports_js_handles_sampling_backward_compatibility_edge_cases_phase_deltas_and_exploratory_toggling",
        proj,
        "js-edge-cases",
        tag_body(&page, "hpc-report-app"),
        &script,
    ) else {
        return;
    };
    assert!(js["legacyOkWarn"].is_null());
    assert_eq!(js["legacyOkHasEnergy"], true);
    assert_eq!(
        js["legacyCoarseWarn"],
        "too few telemetry samples (every 30s): energy and idle time are not comparable"
    );
    assert_eq!(
        js["legacyTolBlockedWarn"],
        "too few telemetry samples (6 samples, every 30s): energy and idle time are not comparable"
    );
    assert_eq!(
        js["countZeroWarn"],
        "too few telemetry samples (0 samples, every 5s): energy and idle time are not comparable"
    );
    assert_eq!(
        js["countOneWarn"],
        "too few telemetry samples (1 sample, every 5s): energy and idle time are not comparable"
    );
    assert!(js["wallZeroWarn"].is_null());
    assert_eq!(js["wallZeroHasEnergy"], true);
    assert_eq!(
        js["dtNullWarn"],
        "too few telemetry samples (6 samples): energy and idle time are not comparable"
    );
    assert_eq!(
        js["ratioOnlyWarn"],
        "too few telemetry samples (15 samples, every 30s): energy and idle time are not comparable"
    );
    assert_eq!(js["ratioOnlyHasEnergy"], false);
    assert_eq!(
        js["mixedPrecWarn"],
        "measured with different sampling (5s vs 30s): energy and idle time are not comparable"
    );
    assert_eq!(
        js["oneUndersampledWarn"],
        "too few telemetry samples (6 samples, every 5s): energy and idle time are not comparable"
    );
    assert_eq!(
        js["toggleAllWarn"],
        "too few telemetry samples (6 samples, every 5s): energy and idle time are not comparable"
    );
    assert_eq!(js["toggleAllHasEnergy"], false);
    assert!(js["toggleCleanWarn"].is_null());
    assert_eq!(js["toggleCleanHasEnergy"], true);
    assert!(js["phaseBlockedEnergy"].is_null());
    assert_eq!(js["phaseBlockedDur"], 27.5);
    assert_eq!(js["phaseCleanEnergy"], 3.0);
    assert_eq!(js["phaseCleanDur"], -30.0);
}

/// Verifies `stats --format json` `sampling_adequacy` contract across:
/// - `tier: "good"` (omits `warning`),
/// - `tier: "insufficient"` (0 samples),
/// - `summary: None` (omits `sampling_adequacy`).
#[test]
fn stats_json_sampling_adequacy_covers_good_insufficient_and_omitted_summary_cases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: adequacy-json\nservices:\n  app:\n    image: busybox\n",
    );

    // 1. Good tier: 25 steady 5s samples over 120s -> tier "good", warning omitted.
    let good_run = [SweepRun::new("73001", "1", 120, 0, 82, 240)];
    write_sweep(proj, &good_run);
    let good_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            "73001",
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&good_out);
    let good_json: Value = serde_json::from_str(&stdout_text(&good_out)).expect("good json");
    assert_eq!(good_json["sampling_adequacy"]["tier"], "good");
    assert_eq!(good_json["sampling_adequacy"]["sample_count"], 25);
    assert_eq!(good_json["sampling_adequacy"]["interval_seconds"], 5);
    assert_eq!(good_json["sampling_adequacy"]["too_few_samples"], false);
    assert_eq!(
        good_json["sampling_adequacy"]["rapid_burst_aliasing"],
        false
    );
    assert!(
        good_json["sampling_adequacy"]
            .as_object()
            .unwrap()
            .get("warning")
            .is_none(),
        "tier: good must omit warning key: {}",
        good_json["sampling_adequacy"]
    );

    // 2. Insufficient tier: 0 samples recorded (meta + finished wall time, empty gpu.jsonl).
    write_tracked_job_files(
        proj,
        &compose,
        &TrackedJobFiles {
            job_id: "73002",
            started_at: T0,
            finished_at: T0 + 90,
            completed: true,
            config_snapshot_yaml: "name: adequacy-json\nservices:\n  app:\n    image: busybox\n",
            gpu_jsonl: "",
            coverage_jsonl: "",
            sampler_meta: Some(json!({
                "interval_seconds": 5,
                "collectors": [{
                    "name": "gpu", "enabled": true, "available": true,
                    "coverage": {
                        "scope": "allocation", "expected_nodes": 1, "observed_nodes": 0,
                        "degraded": true, "notes": []
                    }
                }]
            })),
            host: None,
        },
    );
    let insuff_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            "73002",
            "--summary",
            "--format",
            "json",
        ],
    );
    assert_success(&insuff_out);
    let insuff_json: Value = serde_json::from_str(&stdout_text(&insuff_out)).expect("insuff json");
    assert_eq!(insuff_json["sampling_adequacy"]["tier"], "insufficient");
    assert_eq!(insuff_json["sampling_adequacy"]["sample_count"], 0);
    assert_eq!(insuff_json["sampling_adequacy"]["too_few_samples"], true);
    assert!(
        insuff_json["sampling_adequacy"]["warning"]
            .as_str()
            .is_some_and(|w| w.contains("No telemetry samples"))
    );

    // 3. No summary (live/non-terminal job without --summary): omits `sampling_adequacy`.
    let job_id_open = "73003";
    write_tracked_job_files(
        proj,
        &compose,
        &TrackedJobFiles {
            job_id: job_id_open,
            started_at: T0,
            finished_at: T0 + 60,
            completed: false,
            config_snapshot_yaml: "name: adequacy-json\nservices:\n  app:\n    image: busybox\n",
            gpu_jsonl: "",
            coverage_jsonl: "",
            sampler_meta: None,
            host: None,
        },
    );
    // Replace state.json with a running (non-terminal) service so default `stats`
    // does not auto-promote to `--summary`.
    fs::write(
        proj.join(".hpc-compose")
            .join(job_id_open)
            .join("state.json"),
        serde_json::to_string_pretty(&json!({
            "schema_version": 1,
            "job_id": job_id_open,
            "job_started_at": T0,
            "job_finished_at": null,
            "services": [{
                "service_name": "app",
                "status": "running",
                "started_at": T0,
                "finished_at": null
            }]
        }))
        .unwrap(),
    )
    .expect("open state.json");
    let no_summary_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            proj.to_str().unwrap(),
            "--job-id",
            job_id_open,
            "--format",
            "json",
        ],
    );
    assert_success(&no_summary_out);
    let no_summary_json: Value =
        serde_json::from_str(&stdout_text(&no_summary_out)).expect("no-summary json");
    assert!(
        no_summary_json.get("summary").is_none() || no_summary_json["summary"].is_null(),
        "expected no summary on non-terminal default stats: {no_summary_json}"
    );
    assert!(
        no_summary_json
            .as_object()
            .unwrap()
            .get("sampling_adequacy")
            .is_none(),
        "summary: None must omit sampling_adequacy: {no_summary_json}"
    );
}

#[test]
fn comparison_report_html_svg_confounders_ci_range_and_bundle_round_trip() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let proj = tmp.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        "name: report-bench\nservices:\n  app:\n    image: busybox\n    command: [\"sh\", \"-c\", \"true\"]\n",
    );
    for spec in [
        ReportJobFixtureSpec {
            job_id: "88001",
            gpu_model: "NVIDIA A100-80GB",
            tp_size: "1",
            failed: false,
            with_outage: false,
            power_w: 200.0,
            hostname: "node-a",
        },
        ReportJobFixtureSpec {
            job_id: "88002",
            gpu_model: "NVIDIA A100-80GB",
            tp_size: "2",
            failed: false,
            with_outage: false,
            power_w: 240.0,
            hostname: "node-b",
        },
        ReportJobFixtureSpec {
            job_id: "88003",
            gpu_model: "NVIDIA H100-80GB",
            tp_size: "2",
            failed: false,
            with_outage: false,
            power_w: 280.0,
            hostname: "node-c",
        },
        ReportJobFixtureSpec {
            job_id: "88004",
            gpu_model: "NVIDIA A100-80GB",
            tp_size: "2",
            failed: true,
            with_outage: true,
            power_w: 210.0,
            hostname: "node-d",
        },
    ] {
        write_report_tracked_job(proj, &compose, &spec);
    }

    // Multi-job export with --report seals comparison report.html.
    let bundle_dir = proj.join("bundle-multi");
    let exp = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().unwrap(),
            "--jobs",
            "88001,88002,88003,88004",
            "--out",
            bundle_dir.to_str().unwrap(),
            "--report",
        ],
    );
    assert_success(&exp);
    let ver = run_cli(
        proj,
        &["jobs", "export", "--verify", bundle_dir.to_str().unwrap()],
    );
    assert_success(&ver);
    let bundle_html = fs::read_to_string(bundle_dir.join("report.html")).expect("bundle html");
    assert_zero_cdn_and_valid_csp(&bundle_html);

    // 4-run diff --html & --svg: determinism + confounder + n=3 of 4 CI.
    let c1 = proj.join("cmp1.html");
    let c2 = proj.join("cmp2.html");
    let s1 = proj.join("cmp1.svg");
    for (hp, sp) in [(&c1, Some(&s1)), (&c2, None)] {
        let mut args = vec![
            "--offline",
            "diff",
            "--jobs",
            "88001,88002,88003,88004",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--factor",
            "services.app.environment.TP_SIZE",
            "--html",
            hp.to_str().unwrap(),
        ];
        if let Some(sp) = sp {
            args.push("--svg");
            args.push(sp.to_str().unwrap());
        }
        assert_success(&run_cli(proj, &args));
    }
    let cmp1 = fs::read_to_string(&c1).expect("cmp1");
    let cmp2 = fs::read_to_string(&c2).expect("cmp2");
    assert_eq!(
        cmp1, cmp2,
        "comparison HTML must be byte-for-byte deterministic"
    );
    assert_zero_cdn_and_valid_csp(&cmp1);

    let data_raw = tag_body(&cmp1, "hpc-report-data");
    let payload: Value = serde_json::from_str(data_raw).expect("comparison json");
    assert_eq!(payload["mode"], "comparison");
    assert!(
        payload["model"]["confounder_count"].as_u64().unwrap_or(0) >= 1,
        "A100 vs H100 host difference must be flagged as an uncontrolled confounder"
    );
    let incs = payload["model"]["run_inclusions"].as_array().unwrap();
    assert_eq!(incs.len(), 4);
    assert_eq!(incs[0]["included_by_default"], true);
    assert_eq!(incs[1]["included_by_default"], true);
    assert_eq!(incs[2]["included_by_default"], true);
    assert_eq!(incs[3]["included_by_default"], false);

    let energy_agg = payload["model"]["aggregates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["metric"] == "gpu_energy_wh" && a["group_label"] == "all included runs")
        .expect("overall energy aggregate");
    assert_eq!(energy_agg["included_count"], 3);
    assert_eq!(energy_agg["total_count"], 4);
    assert_eq!(energy_agg["summary_kind"], "ci95");
    assert!(energy_agg["ci95_half_width"].as_f64().is_some());

    // The figure states n per level and its evidence rule: with fewer than
    // three counted runs per level it draws ranges and claims no CI.
    let svg = fs::read_to_string(&s1).expect("cmp svg");
    assert!(
        svg.contains("n per level: TP_SIZE=1: 1 of 1 run · TP_SIZE=2: 2 of 3 runs."),
        "{svg}"
    );
    assert!(svg.contains("Dotted bars: observed range"), "{svg}");
    assert!(!svg.contains("Student-t CI"), "{svg}");

    // 2-run diff --html must emit range_only and NEVER a 95% CI.
    let c_two = proj.join("cmp_two.html");
    assert_success(&run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "88001,88002",
            "--archive-root",
            bundle_dir.to_str().unwrap(),
            "--html",
            c_two.to_str().unwrap(),
        ],
    ));
    let cmp_two = fs::read_to_string(&c_two).expect("cmp_two");
    let data_two = tag_body(&cmp_two, "hpc-report-data");
    let p_two: Value = serde_json::from_str(data_two).expect("cmp_two json");
    let e2 = p_two["model"]["aggregates"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["metric"] == "gpu_energy_wh" && a["group_label"] == "all included runs")
        .expect("n=2 energy aggregate");
    assert_eq!(e2["included_count"], 2);
    assert_eq!(e2["summary_kind"], "range_only");
    assert!(e2.get("ci95_half_width").is_none());
}
