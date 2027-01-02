use super::*;

#[test]
fn telemetry_brief_reads_float_utilization_gaps_nodes_and_coverage() {
    let gpu = vec![
        gpu_row("2026-12-01T10:00:00Z", "node01", serde_json::json!("50")),
        gpu_row("2026-12-01T10:00:05Z", "node01", serde_json::json!(60)),
        // 10:00:10 and 10:00:15 were never written: two missed ticks.
        gpu_row("2026-12-01T10:00:20Z", "node01", serde_json::json!("88.0")),
        gpu_row(
            "2026-12-01T10:00:20Z",
            "node02",
            serde_json::json!("88.5 %"),
        ),
        "not json".to_string(),
    ];
    let cpu = vec![
        serde_json::json!({"sampled_at": "2026-12-01T10:00:20Z", "node": "node01", "cpu_util_pct": 30.0}).to_string(),
        serde_json::json!({"sampled_at": "2026-12-01T10:00:20Z", "node": "node02", "cpu_util_pct": "50"}).to_string(),
    ];
    let coverage = vec![
        serde_json::json!({"ts": 1, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": false}).to_string(),
        serde_json::json!({"ts": 2, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 1, "degraded": false}).to_string(),
        serde_json::json!({"ts": 3, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": true}).to_string(),
        serde_json::json!({"ts": 4, "collector": "gpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": false}).to_string(),
        serde_json::json!({"ts": 4, "collector": "cpu", "expected_nodes": 2, "observed_nodes": 0, "degraded": true}).to_string(),
    ];
    let brief = telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, Some(5)).expect("brief");
    assert_eq!(brief.gpu_util_pct, Some(88.25));
    // All four ticks lie within one 30 s slot: (50 + 60 + 88.25) / 3.
    assert_eq!(brief.gpu_util_history, vec![Some(66)]);
    assert_eq!(brief.cpu_util_history, vec![Some(40)]);
    assert_eq!(brief.history_interval_seconds, Some(30));
    assert_eq!(
        brief.history_end_unix,
        crate::job::observations::parse_scheduler_timestamp("2026-12-01T10:00:20Z")
    );
    // Without meta.json the spacing's lower median (5 s) gives the same slots.
    let inferred = telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, None).expect("brief");
    assert_eq!(inferred.gpu_util_history, brief.gpu_util_history);
    assert_eq!(inferred.history_interval_seconds, Some(30));
    assert_eq!(brief.vram_used_mib, Some(2000));
    assert_eq!(brief.vram_total_mib, Some(80000));
    assert_eq!(brief.power_w, Some(301.0));
    assert_eq!(brief.power_limit_w, Some(800.0));
    assert_eq!(brief.cpu_util_pct, Some(40.0));
    assert_eq!((brief.observed_nodes, brief.expected_nodes), (2, 2));
    assert_eq!(brief.telemetry_uptime_pct, Some(50.0));
    // Two rows without a UUID or index on two nodes: one GPU per node.
    assert_eq!(brief.gpu_count, Some(2));

    // Without coverage records the uptime is the share of expected
    // ticks that were sampled: 10:00:10 and 10:00:15 never were.
    let sampled = telemetry_brief_from_lines(&gpu, &cpu, &[], 2, Some(5)).expect("brief");
    assert_eq!(sampled.telemetry_uptime_pct, Some(60.0));

    assert!(telemetry_brief_from_lines(&[], &[], &coverage, 1, Some(5)).is_none());
}

#[test]
fn telemetry_brief_dates_gpu_and_cpu_samples_separately() {
    // The GPU collector stopped two hours before the newest CPU sample.
    let gpu: Vec<String> = [0, 5, 10]
        .into_iter()
        .map(|offset| sampler_gpu_row(offset, "node01", 0, 95))
        .collect();
    let mut cpu: Vec<String> = (0..=7_210)
        .step_by(5)
        .map(|offset| sampler_cpu_row(offset, "node01", 12.5))
        .collect();
    let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
    assert_eq!(brief.gpu_sampled_at_unix, Some(t0() + 10));
    assert_eq!(brief.cpu_sampled_at_unix, Some(t0() + 7_210));
    // The last GPU readings stay, dated by their own sample time rather
    // than by the newest tick of either file.
    assert_eq!(brief.gpu_util_pct, Some(95.0));
    assert_eq!(brief.history_end_unix, Some(t0() + 7_210));

    // A newest CPU tick without a utilization reading dates nothing, just
    // as it yields no `cpu_util_pct`.
    cpu.push(
        serde_json::json!({"sampled_at": stamp(7_215), "node": "node01", "cpu_util_pct": null})
            .to_string(),
    );
    let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
    assert_eq!(brief.cpu_util_pct, None);
    assert_eq!(brief.cpu_sampled_at_unix, None);
    assert_eq!(brief.gpu_sampled_at_unix, Some(t0() + 10));

    // Without any GPU sample there is no GPU sample time.
    let cpu_only = telemetry_brief_from_lines(&[], &cpu[..3], &[], 1, Some(5)).expect("brief");
    assert_eq!(cpu_only.gpu_sampled_at_unix, None);
    assert_eq!(cpu_only.cpu_sampled_at_unix, Some(t0() + 10));
}

#[test]
fn history_slot_width_is_the_smallest_interval_multiple_of_at_least_thirty_seconds() {
    for (interval, slot) in [
        (1, 30),
        (5, 30),
        (10, 30),
        (15, 30),
        (7, 35),
        (20, 40),
        (30, 30),
        (45, 45),
        (60, 60),
        (0, 30),
    ] {
        assert_eq!(history_slot_seconds(interval), slot, "interval {interval}");
    }
    // 30 slots plus two sampler ticks of slack.
    assert_eq!(metrics_tail_window_seconds(Some(5)), 910);
    assert_eq!(metrics_tail_window_seconds(Some(60)), 1920);
    assert_eq!(metrics_tail_window_seconds(None), 910);
}

#[test]
fn a_five_second_sampler_yields_thirty_slots_of_thirty_seconds_holding_slot_means() {
    // 200 ticks, 5 s apart. The newest 180 (ticks 21..=200) fill the 15
    // minute window; slot `s` (0 is the oldest) holds six of them.
    let (mut gpu, mut cpu) = (Vec::new(), Vec::new());
    for tick in 1..=200_u64 {
        let (gpu_util, cpu_util) = match tick.checked_sub(21) {
            Some(in_window) => {
                let slot = in_window / 6;
                (slot + 2 * (in_window % 2), 2.0 * (slot + 1) as f64)
            }
            None => (100, 100.0),
        };
        gpu.push(sampler_gpu_row(tick * 5, "node01", 0, gpu_util));
        cpu.push(sampler_cpu_row(tick * 5, "node01", cpu_util));
    }
    let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
    // Slot `s` holds the utilizations s, s+2, s, s+2, s, s+2: mean s+1.
    assert_eq!(
        brief.gpu_util_history,
        (1..=30).map(Some).collect::<Vec<Option<u8>>>()
    );
    assert_eq!(
        brief.cpu_util_history,
        (1..=30)
            .map(|slot| Some(2 * slot))
            .collect::<Vec<Option<u8>>>()
    );
    assert_eq!(brief.history_interval_seconds, Some(30));
    assert_eq!(brief.history_end_unix, Some(t0() + 1_000));
    // The latest-sample fields still describe the newest tick alone.
    assert_eq!(brief.gpu_util_pct, Some(31.0));
    assert_eq!(brief.cpu_util_pct, Some(60.0));
    assert_eq!(brief.gpu_count, Some(1));
    // Without coverage records: every expected tick of the window was sampled.
    assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
}

#[test]
fn a_sixty_second_sampler_gets_sixty_second_slots() {
    let gpu: Vec<String> = (1..=40_u64)
        .map(|tick| sampler_gpu_row(tick * 60, "node01", 0, tick))
        .collect();
    let brief = telemetry_brief_from_lines(&gpu, &[], &[], 1, Some(60)).expect("brief");
    assert_eq!(brief.history_interval_seconds, Some(60));
    assert_eq!(brief.history_end_unix, Some(t0() + 2_400));
    assert_eq!(
        brief.gpu_util_history,
        (11..=40).map(Some).collect::<Vec<Option<u8>>>()
    );
    // Without meta.json the observed spacing gives the same slots.
    let inferred = telemetry_brief_from_lines(&gpu, &[], &[], 1, None).expect("brief");
    assert_eq!(inferred.history_interval_seconds, Some(60));
    assert_eq!(inferred.gpu_util_history, brief.gpu_util_history);
}

#[test]
fn a_young_job_sends_fewer_slots_and_a_gap_longer_than_a_slot_sends_null_slots() {
    // Three minutes of 5 s ticks: 36 ticks, the newest at 180 s.
    let ticks = |keep: &dyn Fn(u64) -> bool| -> Vec<String> {
        (1..=36_u64)
            .map(|tick| tick * 5)
            .filter(|offset| keep(*offset))
            .map(|offset| sampler_gpu_row(offset, "node01", 0, 80))
            .collect()
    };
    let young = telemetry_brief_from_lines(&ticks(&|_| true), &[], &[], 1, Some(5)).expect("brief");
    assert_eq!(young.gpu_util_history, vec![Some(80); 6]);
    assert_eq!(young.history_interval_seconds, Some(30));

    // Nothing was sampled from 65 s to 150 s: the slots (60, 90],
    // (90, 120] and (120, 150] hold no tick. They are gaps, never 0 %.
    let gapped = telemetry_brief_from_lines(
        &ticks(&|offset| !(65..=150).contains(&offset)),
        &[],
        &[],
        1,
        Some(5),
    )
    .expect("brief");
    assert_eq!(
        gapped.gpu_util_history,
        vec![Some(80), Some(80), None, None, None, Some(80)]
    );
    // 18 of the 36 expected ticks were sampled.
    assert_eq!(gapped.telemetry_uptime_pct, Some(50.0));
}

#[test]
fn gpu_and_cpu_histories_share_slots_and_each_marks_only_its_own_gaps() {
    // CPU samples for four minutes, except from 125 s to 150 s. GPU rows
    // only start after the first minute.
    let cpu: Vec<String> = (1..=48_u64)
        .map(|tick| tick * 5)
        .filter(|offset| !(125..=150).contains(offset))
        .map(|offset| sampler_cpu_row(offset, "node01", 40.0))
        .collect();
    let gpu: Vec<String> = (13..=48_u64)
        .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
        .collect();
    let brief = telemetry_brief_from_lines(&gpu, &cpu, &[], 1, Some(5)).expect("brief");
    // Eight slots back from 240 s; both histories have all of them.
    assert_eq!(
        brief.gpu_util_history,
        vec![
            None,
            None,
            Some(90),
            Some(90),
            Some(90),
            Some(90),
            Some(90),
            Some(90)
        ]
    );
    assert_eq!(
        brief.cpu_util_history,
        vec![
            Some(40),
            Some(40),
            Some(40),
            Some(40),
            None,
            Some(40),
            Some(40),
            Some(40)
        ]
    );
    assert_eq!(brief.history_interval_seconds, Some(30));
    assert_eq!(brief.history_end_unix, Some(t0() + 240));
}

#[test]
fn metrics_tail_covers_the_history_window_for_eight_gpu_and_one_gpu_jobs() {
    use std::collections::BTreeMap;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let window = metrics_tail_window_seconds(Some(5));
    // One hour at 5 s: two nodes with four GPUs each, and one GPU.
    for (nodes, gpus_per_node) in [(vec!["node01", "node02"], 4_u32), (vec!["node01"], 1)] {
        let rows_per_tick = nodes.len() * gpus_per_node as usize;
        let mut content = String::new();
        for tick in 1..=720_u64 {
            for node in &nodes {
                for index in 0..gpus_per_node {
                    content.push_str(&sampler_gpu_row(tick * 5, node, index, 90));
                    content.push('\n');
                }
            }
        }
        let path = tmp.path().join(format!("gpu-{rows_per_tick}.jsonl"));
        fs::write(&path, &content).expect("write gpu");

        let tail = read_metrics_tail(&path, window);
        assert!(!tail.reaches_file_start);
        let mut rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
        for line in &tail.lines {
            *rows_by_tick
                .entry(metrics_line_timestamp(line).expect("a complete row"))
                .or_default() += 1;
        }
        let (oldest, newest) = (
            *rows_by_tick.keys().next().expect("oldest tick"),
            *rows_by_tick.keys().next_back().expect("newest tick"),
        );
        assert_eq!(newest, t0() + 3_600);
        assert!(
            newest - oldest >= 900,
            "{rows_per_tick} rows per tick: the tail spans {} s",
            newest - oldest
        );
        assert!(
            rows_by_tick.values().all(|rows| *rows == rows_per_tick),
            "every tick of the tail is complete"
        );
        // A bounded read: well under the file and under the cap.
        let bytes: usize = tail.lines.iter().map(|line| line.len() + 1).sum();
        assert!(bytes as u64 <= STATUS_METRICS_TAIL_MAX_BYTES);
        assert!(bytes < content.len() / 2, "{bytes} of {}", content.len());

        // The brief built from it has the full 30 slots of 30 s.
        let brief = telemetry_brief(
            &tail,
            &whole_file(&[]),
            &whole_file(&[]),
            &TelemetryBriefInputs {
                expected_nodes: nodes.len(),
                interval_seconds: Some(5),
                window: None,
                known_wall_seconds: None,
                patterns: None,
            },
        )
        .expect("brief");
        assert_eq!(brief.gpu_util_history, vec![Some(90); 30]);
        assert_eq!(brief.gpu_count, Some(rows_per_tick as u32));
    }
}

#[test]
fn metrics_tail_stops_at_the_byte_cap_with_complete_ticks_only() {
    use std::collections::BTreeMap;

    // Thirty-two nodes with eight GPUs each: 256 rows per tick.
    let tmp = tempfile::tempdir().expect("tmpdir");
    let path = tmp.path().join("gpu.jsonl");
    let mut content = String::new();
    for tick in 1..=120_u64 {
        for node in 0..32 {
            for index in 0..8 {
                let row = sampler_gpu_row(tick * 5, &format!("node{node:02}"), index, 90);
                content.push_str(&row);
                content.push('\n');
            }
        }
    }
    assert!(content.len() as u64 > 2 * STATUS_METRICS_TAIL_MAX_BYTES);
    fs::write(&path, &content).expect("write gpu");

    let tail = read_metrics_tail(&path, metrics_tail_window_seconds(Some(5)));
    assert!(!tail.reaches_file_start);
    let bytes: usize = tail.lines.iter().map(|line| line.len() + 1).sum();
    assert!(bytes as u64 <= STATUS_METRICS_TAIL_MAX_BYTES);
    let mut rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
    for line in &tail.lines {
        *rows_by_tick
            .entry(metrics_line_timestamp(line).expect("a complete row"))
            .or_default() += 1;
    }
    assert!(rows_by_tick.values().all(|rows| *rows == 256));
    // The cap holds about 40 of these ticks, far less than 15 minutes.
    let ticks = rows_by_tick.len();
    assert!((30..60).contains(&ticks), "{ticks} ticks");

    // What a finished job gets: the newest tick complete, although one
    // tick of this fleet is larger than the first read, and little more.
    let latest = read_metrics_tail(&path, metrics_latest_tick_window_seconds(Some(5)));
    let mut latest_rows_by_tick: BTreeMap<u64, usize> = BTreeMap::new();
    for line in &latest.lines {
        *latest_rows_by_tick
            .entry(metrics_line_timestamp(line).expect("a complete row"))
            .or_default() += 1;
    }
    assert!((1..=4).contains(&latest_rows_by_tick.len()));
    assert!(latest_rows_by_tick.values().all(|rows| *rows == 256));
    assert_eq!(
        latest_rows_by_tick.keys().next_back(),
        rows_by_tick.keys().next_back()
    );

    let brief = telemetry_brief(
        &tail,
        &whole_file(&[]),
        &whole_file(&[]),
        &TelemetryBriefInputs {
            expected_nodes: 32,
            interval_seconds: Some(5),
            window: None,
            known_wall_seconds: None,
            patterns: None,
        },
    )
    .expect("brief");
    // The job ran before the oldest tick that was read: the slots the
    // read did not reach are gaps, neither invented nor left out.
    let read_slots = (ticks * 5).div_ceil(30);
    assert_eq!(brief.gpu_util_history.len(), STATUS_GPU_HISTORY_LEN);
    let (unread, read) = brief
        .gpu_util_history
        .split_at(STATUS_GPU_HISTORY_LEN - read_slots);
    assert!(unread.iter().all(Option::is_none));
    assert!(read.iter().all(|slot| *slot == Some(90)));
    assert_eq!(brief.gpu_count, Some(256));
    // Uptime is judged on what was read.
    assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
}

#[test]
fn metrics_tail_reads_short_empty_and_missing_files_and_never_a_cut_line() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let window = metrics_tail_window_seconds(Some(5));

    // Shorter than the window: the whole file.
    let short = tmp.path().join("short.jsonl");
    let rows: Vec<String> = (1..=10_u64)
        .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
        .collect();
    fs::write(&short, rows.join("\n") + "\n").expect("write short");
    let tail = read_metrics_tail(&short, window);
    assert!(tail.reaches_file_start);
    assert_eq!(tail.lines, rows);

    // Empty and missing files have no lines.
    let empty = tmp.path().join("empty.jsonl");
    fs::write(&empty, "").expect("write empty");
    assert!(read_metrics_tail(&empty, window).lines.is_empty());
    assert!(
        read_metrics_tail(&tmp.path().join("missing.jsonl"), window)
            .lines
            .is_empty()
    );

    // A read that starts in the middle of a row: with a 10 s window the
    // first read is enough, and it begins inside a row.
    let long = tmp.path().join("long.jsonl");
    let rows: Vec<String> = (1..=400_u64)
        .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, 90))
        .collect();
    let row_bytes = rows[0].len() as u64 + 1;
    assert!(rows.iter().all(|row| row.len() as u64 + 1 == row_bytes));
    assert_ne!(STATUS_METRICS_TAIL_INITIAL_BYTES % row_bytes, 0);
    fs::write(&long, rows.join("\n") + "\n").expect("write long");
    let tail = read_metrics_tail(&long, 10);
    assert!(!tail.reaches_file_start);
    // The cut row is dropped, and with it the oldest complete tick,
    // which a read may have cut too.
    let complete_rows = (STATUS_METRICS_TAIL_INITIAL_BYTES / row_bytes) as usize;
    assert_eq!(tail.lines.len(), complete_rows - 1);
    assert_eq!(tail.lines[..], rows[rows.len() - (complete_rows - 1)..]);

    // A last row the sampler is still writing is no sample.
    let mut torn = rows[..3].to_vec();
    torn.push(r#"{"sampled_at":"2026-12-01T10:00:20Z","node":"node01","utiliz"#.to_string());
    let brief = telemetry_brief_from_lines(&torn, &[], &[], 1, Some(5)).expect("brief");
    assert_eq!(brief.history_end_unix, Some(t0() + 15));
}

/// Two nodes, 5 s sampler, 200 ticks. node02 has a MIG-enabled board with
/// two slices next to a plain GPU; node01 has two plain GPUs. Every GPU
/// follows the same 30 s sawtooth (four busy ticks, two starved ones).
fn rich_running_job_tails() -> (Vec<String>, Vec<String>, Vec<String>) {
    let (mut gpu, mut cpu, mut coverage) = (Vec::new(), Vec::new(), Vec::new());
    for tick in 1..=200_u64 {
        let offset = tick * 5;
        let util = if tick % 6 < 4 { 95 } else { 30 };
        gpu.push(sampler_gpu_row(offset, "node01", 0, util));
        gpu.push(sampler_gpu_row(offset, "node01", 1, util));
        gpu.push(sampler_gpu_row(offset, "node02", 0, util));
        gpu.push(sampler_gpu_row(offset, "node02", 1, util));
        for slice in 0..2 {
            gpu.push(
                serde_json::json!({
                    "sampled_at": stamp(offset),
                    "node": "node02",
                    "collector": "nvidia-smi",
                    "vendor": "nvidia",
                    "device_kind": "mig",
                    "parent_uuid": "GPU-node02-1",
                    "mig_profile": "3g.40gb",
                    "index": format!("1:{slice}"),
                    "uuid": format!("MIG-node02-1-{slice}"),
                    "name": "NVIDIA A100-SXM4-80GB (MIG 3g.40gb)",
                    "utilization_gpu": null,
                    "memory_used_mib": null,
                    "memory_total_mib": null,
                    "power_draw_w": null,
                    "power_limit_w": null,
                })
                .to_string(),
            );
        }
        for node in ["node01", "node02"] {
            cpu.push(sampler_cpu_row(offset, node, 40.0));
        }
        coverage.push(sampler_coverage_row(offset, "gpu", 2, 2));
        coverage.push(sampler_coverage_row(offset, "cpu", 2, 2));
    }
    (gpu, cpu, coverage)
}

#[test]
fn telemetry_brief_of_a_rich_running_job_carries_every_new_field() {
    let (gpu, cpu, coverage) = rich_running_job_tails();
    let inputs = TelemetryBriefInputs {
        expected_nodes: 2,
        interval_seconds: Some(5),
        window: None,
        known_wall_seconds: None,
        patterns: Some(PatternBriefInputs {
            coverage_already_reported: false,
            declared_idle_gpu: &|_| Vec::new(),
        }),
    };
    let brief = telemetry_brief(
        &whole_file(&gpu),
        &whole_file(&cpu),
        &whole_file(&coverage),
        &inputs,
    )
    .expect("brief");

    // Four physical GPUs: the MIG board counts once, not once per slice.
    assert_eq!(brief.gpu_count, Some(4));
    assert_eq!(brief.history_interval_seconds, Some(30));
    assert_eq!(brief.history_end_unix, Some(t0() + 1_000));
    // Each 30 s slot holds one period: (4 × 95 + 2 × 30) / 6.
    assert_eq!(brief.gpu_util_history, vec![Some(73); 30]);
    assert_eq!(brief.cpu_util_history, vec![Some(40); 30]);
    assert_eq!(brief.telemetry_uptime_pct, Some(100.0));
    assert_eq!(brief.pattern_window_seconds, Some(900));
    assert_eq!(finding_ids(&brief), ["periodic_dips"]);
    let dips = &brief.pattern_findings[0];
    assert_eq!(dips.severity, "warn");
    assert_eq!(dips.title, "Periodic GPU utilization dips");
    assert_eq!(dips.short_summary, "dips to 30% about every 30s");
    assert!(
        dips.summary
            .starts_with("GPU utilization swings between 30% and 95%")
    );

    let json = serde_json::to_value(&brief).expect("json");
    let object = json.as_object().expect("object");
    for key in [
        "gpu_count",
        "history_interval_seconds",
        "history_end_unix",
        "cpu_util_history",
        "pattern_findings",
        "pattern_window_seconds",
    ] {
        assert!(object.contains_key(key), "missing {key}");
    }
    let mut finding_keys: Vec<&str> = json["pattern_findings"][0]
        .as_object()
        .expect("finding")
        .keys()
        .map(String::as_str)
        .collect();
    finding_keys.sort_unstable();
    assert_eq!(
        finding_keys,
        ["id", "severity", "short_summary", "summary", "title"]
    );
    for finding in &brief.pattern_findings {
        assert!(finding.short_summary.chars().count() <= 40);
        assert!(
            !finding.id.is_empty()
                && finding
                    .id
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
        );
    }
    assert!(
        brief.pattern_findings.len() <= crate::insight::run_telemetry::STATUS_PATTERN_FINDINGS_MAX
    );

    // The same job once it is no longer running: no findings, no window.
    let finished = telemetry_brief_from_lines(&gpu, &cpu, &coverage, 2, Some(5)).expect("brief");
    assert!(finished.pattern_findings.is_empty());
    assert_eq!(finished.pattern_window_seconds, None);
    assert_eq!(finished.gpu_util_history, brief.gpu_util_history);
    let json = serde_json::to_value(&finished).expect("json");
    assert!(json.get("pattern_findings").is_none());
    assert!(json.get("pattern_window_seconds").is_none());
}

#[test]
fn telemetry_brief_of_a_cpu_only_job_has_a_cpu_history_and_no_gpu_fields() {
    let cpu: Vec<String> = (1..=36_u64)
        .map(|tick| sampler_cpu_row(tick * 5, "node01", 55.0))
        .collect();
    let brief = running_brief(&whole_file(&[]), &cpu, false);
    assert_eq!(brief.cpu_util_history, vec![Some(55); 6]);
    assert_eq!(brief.history_interval_seconds, Some(30));
    assert_eq!(brief.history_end_unix, Some(t0() + 180));
    assert_eq!(brief.pattern_window_seconds, Some(180));
    assert!(brief.pattern_findings.is_empty());
    assert_eq!(brief.cpu_sampled_at_unix, Some(t0() + 180));
    assert_eq!(brief.gpu_sampled_at_unix, None);

    // What is unknown is absent: not null, not zero, not an empty list.
    let json = serde_json::to_value(&brief).expect("json");
    let mut keys: Vec<&str> = json
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "cpu_sampled_at_unix",
            "cpu_util_history",
            "cpu_util_pct",
            "expected_nodes",
            "history_end_unix",
            "history_interval_seconds",
            "observed_nodes",
            "pattern_window_seconds",
        ]
    );
}

#[test]
fn start_dependent_findings_need_a_tail_that_reaches_the_first_sample() {
    // A young job: one idle minute, then four busy ones, with GPU memory
    // growing by 50 MiB per tick throughout.
    let young: Vec<String> = (1..=60_u64)
        .map(|tick| {
            let util = if tick <= 12 { 1 } else { 90 };
            sampler_gpu_row_with_memory(tick * 5, "node01", 0, util, 20_000 + 50 * tick)
        })
        .collect();
    let brief = running_brief(&whole_file(&young), &[], false);
    assert_eq!(finding_ids(&brief), ["startup_idle", "vram_growth"]);
    assert_eq!(
        brief.pattern_findings[0].short_summary,
        "GPUs idle for the first 1m"
    );
    assert_eq!(
        brief.pattern_findings[1].short_summary,
        "GPU memory +600 MiB/min"
    );
    assert_eq!(brief.pattern_window_seconds, Some(300));

    // The same rows as the tail of a longer file: what looks like the
    // start of the run is only the start of the read.
    let mid_file = MetricsTail {
        lines: young.clone(),
        reaches_file_start: false,
    };
    assert!(
        running_brief(&mid_file, &[], false)
            .pattern_findings
            .is_empty()
    );

    // A file read from its first line whose oldest rows lie before the
    // 15 minute window: the window does not start with the run either.
    let old: Vec<String> = (1..=200_u64)
        .map(|tick| {
            let util = if (21..=80).contains(&tick) { 1 } else { 90 };
            sampler_gpu_row_with_memory(tick * 5, "node01", 0, util, 20_000 + 50 * tick)
        })
        .collect();
    assert!(
        running_brief(&whole_file(&old), &[], false)
            .pattern_findings
            .is_empty()
    );
    // Exactly the rows of that window, as a whole file, do show both.
    assert_eq!(
        finding_ids(&running_brief(&whole_file(&old[20..]), &[], false)),
        ["startup_idle", "vram_growth"]
    );
}

#[test]
fn telemetry_gaps_finding_is_left_to_the_attention_summary_when_it_reports_coverage() {
    // One minute without samples in an otherwise steady run.
    let gpu: Vec<String> = (1..=180_u64)
        .map(|tick| tick * 5)
        .filter(|offset| !(300..=355).contains(offset))
        .map(|offset| sampler_gpu_row(offset, "node01", 0, 90))
        .collect();
    let brief = running_brief(&whole_file(&gpu), &[], false);
    assert_eq!(finding_ids(&brief), ["telemetry_gaps"]);
    assert_eq!(
        brief.pattern_findings[0].short_summary,
        "1 gap, 1m unobserved"
    );
    assert_eq!(brief.pattern_findings[0].severity, "info");

    // The attention summary already states the coverage problem with the
    // uptime: the card must not say it twice in different numbers.
    let reported = running_brief(&whole_file(&gpu), &[], true);
    assert!(reported.pattern_findings.is_empty());
    assert_eq!(
        reported.pattern_window_seconds,
        brief.pattern_window_seconds
    );
}

#[test]
fn declared_idle_gpu_phases_do_not_count_as_startup_idle() {
    let gpu: Vec<String> = (1..=60_u64)
        .map(|tick| sampler_gpu_row(tick * 5, "node01", 0, if tick <= 12 { 1 } else { 90 }))
        .collect();
    let brief_with =
        |declared_idle_gpu: &dyn Fn(u64) -> Vec<crate::insight::run_telemetry::PhaseInterval>| {
            telemetry_brief(
                &whole_file(&gpu),
                &whole_file(&[]),
                &whole_file(&[]),
                &TelemetryBriefInputs {
                    expected_nodes: 1,
                    interval_seconds: Some(5),
                    window: None,
                    known_wall_seconds: None,
                    patterns: Some(PatternBriefInputs {
                        coverage_already_reported: false,
                        declared_idle_gpu,
                    }),
                },
            )
            .expect("brief")
        };
    assert_eq!(finding_ids(&brief_with(&|_| Vec::new())), ["startup_idle"]);

    // A `stage_weights` phase that expects an idle GPU covers the first
    // minute; it started before the first sample.
    let staged = brief_with(&|newest_tick_unix| {
        assert_eq!(newest_tick_unix, t0() + 300);
        vec![crate::insight::run_telemetry::PhaseInterval {
            name: "stage_weights".to_string(),
            track: "main".to_string(),
            start_unix: t0() - 20,
            end_unix: t0() + 60,
            expect_idle_gpu: true,
            expect_idle_cpu: false,
        }]
    });
    assert!(staged.pattern_findings.is_empty());

    // A phase that ended before the first sample excuses nothing.
    let earlier = brief_with(&|_| {
        vec![crate::insight::run_telemetry::PhaseInterval {
            name: "stage_weights".to_string(),
            track: "main".to_string(),
            start_unix: t0() - 120,
            end_unix: t0() - 60,
            expect_idle_gpu: true,
            expect_idle_cpu: false,
        }]
    });
    assert_eq!(finding_ids(&earlier), ["startup_idle"]);
}
