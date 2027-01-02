use std::fs;

use super::*;

fn sample_record(root: &Path, job_id: &str, snapshot_yaml: Option<String>) -> SubmissionRecord {
    SubmissionRecord {
        schema_version: 3,
        backend: super::super::model::SubmissionBackend::Slurm,
        kind: super::super::model::SubmissionKind::Main,
        job_id: job_id.into(),
        submitted_at: 1_700_000_000,
        compose_file: root.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
        script_path: root.join(format!(".hpc-compose/jobs/{job_id}.sbatch")),
        cache_dir: root.join("cache"),
        runtime_root: None,
        batch_log: root.join(format!(".hpc-compose/logs/hpc-compose-{job_id}.out")),
        batch_log_managed: true,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: snapshot_yaml,
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
    }
}

#[test]
fn parses_sidecar_wall_clock_and_step_indexed_log_extracts() {
    let mut series = BTreeMap::new();
    parse_sidecar_jsonl(
        "{\"ts\":1700000005.5,\"metric\":\"train_loss\",\"value\":2.5,\"step\":10,\"direction\":\"lower_is_better\"}\n\
         not json at all\n\
         {\"ts\":1700000015.5,\"metric\":\"train_loss\",\"value\":1.25,\"step\":20}\n",
        &mut series,
    );
    let loss = series
        .remove("train_loss")
        .expect("train_loss")
        .finalize(1_700_000_000, 30.0, None)
        .expect("finalized");
    assert_eq!(loss.source, AppMetricSource::Sidecar);
    assert_eq!(loss.time_basis, AppMetricTimeBasis::WallClock);
    assert_eq!(loss.count, 2);
    assert_eq!(loss.first, 2.5);
    assert_eq!(loss.last, 1.25);
    assert_eq!(loss.points[0].rel_s, Some(5.5));
    assert_eq!(loss.points[1].rel_s, Some(15.5));

    // Log extraction with ISO-8601 timestamps aligns to the job clock.
    let rule_ts = ExtractRuleSpec {
        name: "eval_acc".to_string(),
        service: "trainer".to_string(),
        pattern: r"step=(?P<step>\d+)\s+acc=(?P<value>[0-9.]+)".to_string(),
        unit: Some("%".to_string()),
        direction: Some(MetricDirection::HigherIsBetter),
    };
    let mut ts_series = BTreeMap::new();
    extract_rules_from_log(
        "2026-12-15T10:00:05Z INFO step=10 acc=62.5\n\
         2026-12-15T10:00:15Z INFO step=20 acc=78.0\n",
        &[&rule_ts],
        &mut ts_series,
    );
    let t0 = parse_rfc3339_utc_unix("2026-12-15T10:00:00Z").expect("t0");
    let acc = ts_series
        .remove("eval_acc")
        .expect("eval_acc")
        .finalize(t0, 30.0, None)
        .expect("finalized");
    assert_eq!(acc.source, AppMetricSource::LogExtract);
    assert_eq!(acc.time_basis, AppMetricTimeBasis::LogTimestamp);
    assert_eq!(acc.points[0].rel_s, Some(5.0));
    assert_eq!(acc.points[1].rel_s, Some(15.0));
    assert_eq!(acc.points[1].step, Some(20.0));

    // Log extraction WITHOUT timestamps stays honestly step-indexed.
    let mut step_series = BTreeMap::new();
    extract_rules_from_log(
        "step=100 acc=60.0\nstep=200 acc=80.0\n",
        &[&rule_ts],
        &mut step_series,
    );
    let step_acc = step_series
        .remove("eval_acc")
        .expect("step acc")
        .finalize(t0, 30.0, None)
        .expect("finalized");
    assert_eq!(step_acc.time_basis, AppMetricTimeBasis::StepIndexed);
    assert_eq!(step_acc.points[0].rel_s, None);
    assert_eq!(step_acc.points[0].step, Some(100.0));
    assert_eq!(step_acc.points[1].step, Some(200.0));
}

#[test]
fn downsampling_preserves_spikes_falling_extrema_and_bounds_length() {
    let mut pts = Vec::new();
    for i in 0..2000 {
        let v = match i {
            777 => 999.0,                        // spike
            779 => -500.0,                       // valley right after spike (max_idx < min_idx)
            _ if (200..400).contains(&i) => 5.0, // flat constant region (min_idx == max_idx)
            _ => 1.0,
        };
        pts.push(AppMetricPoint {
            ts_unix: Some(1_700_000_000.0 + i as f64),
            rel_s: Some(i as f64),
            step: Some(i as f64),
            value: v,
        });
    }
    let (out, downsampled) = downsample_preserving_extrema(pts);
    assert!(downsampled);
    assert!(out.len() <= MAX_REPORT_POINTS_PER_SERIES);
    assert!(
        out.iter().any(|p| (p.value - 999.0).abs() < 1e-6),
        "spike value must be preserved by extrema-preserving downsampling"
    );
    assert!(
        out.iter().any(|p| (p.value - (-500.0)).abs() < 1e-6),
        "valley after spike must be preserved in index order"
    );
    let spike_pos = out
        .iter()
        .position(|p| (p.value - 999.0).abs() < 1e-6)
        .expect("spike");
    let valley_pos = out
        .iter()
        .position(|p| (p.value - (-500.0)).abs() < 1e-6)
        .expect("valley");
    assert!(spike_pos < valley_pos);
    assert_eq!(round4(-0.00001).to_bits(), 0.0_f64.to_bits());
    assert_eq!(round6(-0.0000001).to_bits(), 0.0_f64.to_bits());
}

#[test]
fn utf8_log_lines_timezone_offsets_unnamed_captures_and_window_clipping_are_safe() {
    // Multi-byte UTF-8 characters near pseudo-timestamp separators must never panic.
    assert_eq!(
        detect_iso_timestamp_in_line("0éé-éé-ééTéé:éé:éé loss=1.0"),
        None
    );
    assert_eq!(detect_iso_timestamp_in_line("short"), None);

    // Non-UTC RFC 3339 offsets, comma fractional seconds, compact offsets, and lowercase z.
    let utc_base = parse_rfc3339_utc_unix("2026-12-15T10:00:05Z").expect("utc") as f64;
    assert_eq!(
        detect_iso_timestamp_in_line("2026-12-15T11:00:05.250+01:00 INFO loss=1.0"),
        Some(utc_base + 0.25)
    );
    assert_eq!(
        parse_captured_timestamp("2026-12-15T05:00:05.500-05:00"),
        Some(utc_base + 0.5)
    );
    assert_eq!(
        parse_captured_timestamp("2026-12-15 10:00:05,125z"),
        Some(utc_base + 0.125)
    );
    assert_eq!(
        parse_captured_timestamp("2026-12-15T12:00:05+0200"),
        Some(utc_base)
    );
    assert_eq!(
        parse_captured_timestamp("2026-12-15T04:30:05-0530"),
        Some(utc_base)
    );
    assert_eq!(
        parse_captured_timestamp("1700000005.5"),
        Some(1_700_000_005.5)
    );
    // Rejected timestamps: small epoch, malformed/out-of-range offsets, trailing junk, pre-epoch.
    assert_eq!(parse_captured_timestamp("12345.0"), None);
    assert_eq!(parse_captured_timestamp("2026-12-15T10:00:05+25:00"), None);
    assert_eq!(parse_captured_timestamp("2026-12-15T10:00:05+10:60"), None);
    assert_eq!(parse_captured_timestamp("2026-12-15T10:00:05+12"), None);
    assert_eq!(parse_captured_timestamp("2026-12-15T10:00:05Z extra"), None);
    assert_eq!(parse_captured_timestamp("1970-01-01T00:00:00+02:00"), None);
    assert_eq!(parse_iso_timestamp_prefix(b"too-short"), None);

    // Named `step` group must never be extracted as the metric value when an unnamed group follows.
    let rule = ExtractRuleSpec {
        name: "loss".to_string(),
        service: "trainer".to_string(),
        pattern: r"step=(?P<step>\d+)\s+loss=([0-9.]+)".to_string(),
        unit: None,
        direction: Some(MetricDirection::LowerIsBetter),
    };
    let mut out = BTreeMap::new();
    extract_rules_from_log("step=42 loss=0.75\n", &[&rule], &mut out);
    let s = out
        .remove("loss")
        .expect("loss series")
        .finalize(0, 10.0, None)
        .expect("finalized loss");
    assert_eq!(s.last, 0.75);
    assert_eq!(s.points[0].step, Some(42.0));

    // Window clipping runs BEFORE downsampling so windowed stats keep full precision.
    let builder = RawSeriesBuilder {
        name: "metric".to_string(),
        service: None,
        unit: None,
        direction: None,
        source: AppMetricSource::Sidecar,
        explicit_time_basis: Some(AppMetricTimeBasis::WallClock),
        samples: (0..2_000)
            .map(|i| RawSample {
                ts_unix: Some(1_700_000_000.0 + i as f64),
                step: None,
                value: i as f64,
            })
            .collect(),
    };
    let _ = builder.resolve_time_basis();
    let clipped = builder
        .finalize(1_700_000_000, 2_000.0, Some((1_700_000_100, 1_700_000_199)))
        .expect("clipped");
    assert_eq!(clipped.count, 100);
    assert!(!clipped.downsampled);
    assert_eq!(clipped.first, 100.0);
    assert_eq!(clipped.last, 199.0);
}

#[test]
fn finalize_handles_empty_samples_empty_window_and_boundary_rel_s_clamping() {
    let empty = RawSeriesBuilder {
        name: "empty".into(),
        service: None,
        unit: Some(String::new()),
        direction: None,
        source: AppMetricSource::Sidecar,
        explicit_time_basis: None,
        samples: Vec::new(),
    };
    assert!(empty.finalize(1_700_000_000, 10.0, None).is_none());

    let out_of_window = RawSeriesBuilder {
        name: "clipped".into(),
        service: None,
        unit: None,
        direction: None,
        source: AppMetricSource::Sidecar,
        explicit_time_basis: None,
        samples: vec![RawSample {
            ts_unix: Some(1_700_000_005.0),
            step: None,
            value: 1.0,
        }],
    };
    assert!(
        out_of_window
            .finalize(1_700_000_000, 10.0, Some((1_700_000_100, 1_700_000_200)))
            .is_none()
    );

    // Tiny rounding drift at lower (-0.25s) and upper (span + 0.25s) bounds clamps cleanly.
    let drift = RawSeriesBuilder {
        name: "drift".into(),
        service: None,
        unit: Some(String::new()),
        direction: None,
        source: AppMetricSource::Sidecar,
        explicit_time_basis: None,
        samples: vec![
            RawSample {
                ts_unix: Some(1_700_000_000.0 - 0.25),
                step: None,
                value: 1.0,
            },
            RawSample {
                ts_unix: Some(1_700_000_030.25),
                step: None,
                value: 2.0,
            },
        ],
    };
    let finalized = drift.finalize(1_700_000_000, 30.0, None).expect("drift");
    assert_eq!(finalized.unit, None);
    assert_eq!(finalized.points[0].rel_s, Some(0.0));
    assert_eq!(finalized.points[1].rel_s, Some(30.0));
}

#[test]
fn extract_confines_log_reads_inside_job_log_dir_even_without_archive_boundary() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let secret_log = root.join("secret.log");
    fs::write(&secret_log, "2026-12-15T10:00:05Z val=999.0\n").expect("write secret");
    let job_root = root.join(".hpc-compose/42");
    fs::create_dir_all(job_root.join("logs")).expect("logs");
    let record = sample_record(
        root,
        "42",
        Some(
            "name: evil\nx-slurm:\n  extract:\n    - name: leak\n      service: '../../../secret'\n      pattern: 'val=([0-9.]+)'\nservices:\n  app:\n    image: busybox\n"
                .to_string(),
        ),
    );
    let series = load_app_metrics_for_record(&record, 1_700_000_000, 30.0, None, None);
    assert!(
        series.is_empty(),
        "path traversal outside log_dir must be rejected: {series:?}"
    );
}

#[test]
fn parse_app_metrics_sidecar_str_finalizes_valid_rows_and_ignores_corrupt_lines() {
    let content = concat!(
        "\n",
        "{\"metric\":\"loss\",\"step\":1,\"value\":2.5,\"unit\":\"nats\"}\n",
        "not-json\n",
        "{\"name\":\"loss\",\"step\":2,\"value\":1.25,\"service\":\"trainer\",\"direction\":\"lower_is_better\"}\n",
        "{\"name\":\"bad\\u0007name\",\"value\":1.0}\n",
        "{\"name\":\"\",\"value\":1.0}\n",
        "{\"name\":\"zero_ts\",\"ts\":0.0,\"value\":3.0,\"time_basis\":\"step_indexed\"}\n"
    );
    let series = parse_app_metrics_sidecar_str(content, 1_700_000_000, 60.0, None);
    assert_eq!(series.len(), 2);
    let loss = series.iter().find(|s| s.name == "loss").expect("loss");
    assert_eq!(loss.count, 2);
    assert_eq!(loss.min, 1.25);
    assert_eq!(loss.max, 2.5);
    assert_eq!(loss.service.as_deref(), Some("trainer"));
    assert_eq!(loss.direction, Some(MetricDirection::LowerIsBetter));

    let zero_ts = series
        .iter()
        .find(|s| s.name == "zero_ts")
        .expect("zero_ts");
    assert_eq!(zero_ts.time_basis, AppMetricTimeBasis::StepIndexed);
    assert_eq!(zero_ts.points[0].ts_unix, None);
    assert_eq!(zero_ts.points[0].step, Some(1.0));
}

#[test]
fn sidecar_and_log_extract_enforce_metric_cap_ansi_stripping_ts_capture_and_precedence() {
    // 1. MAX_METRICS_PER_RUN cap drops 33rd distinct metric in sidecar while keeping updates to existing ones.
    let mut big_sidecar = String::new();
    for i in 0..=MAX_METRICS_PER_RUN {
        big_sidecar.push_str(&format!("{{\"metric\":\"m{i:02}\",\"value\":{i}}}\n"));
    }
    big_sidecar.push_str("{\"metric\":\"m00\",\"value\":99,\"unit\":\"ms\"}\n");
    let capped = parse_app_metrics_sidecar_str(&big_sidecar, 0, 10.0, None);
    assert_eq!(capped.len(), MAX_METRICS_PER_RUN);
    assert!(
        !capped
            .iter()
            .any(|s| s.name == format!("m{MAX_METRICS_PER_RUN:02}"))
    );
    let m00 = capped.iter().find(|s| s.name == "m00").expect("m00");
    assert_eq!(m00.count, 2);
    assert_eq!(m00.unit.as_deref(), Some("ms"));

    // 2. extract_rules_from_log skips invalid regexes, strips ANSI escape codes + bare ESC,
    //    parses captured (?P<ts>...) epoch timestamps, skips non-numeric captures, and enforces cap.
    let bad_rule = ExtractRuleSpec {
        name: "bad".into(),
        service: "trainer".into(),
        pattern: "[unclosed".into(),
        unit: None,
        direction: None,
    };
    let mut empty_out = BTreeMap::new();
    extract_rules_from_log("loss=1.0\n", &[&bad_rule], &mut empty_out);
    assert!(empty_out.is_empty());

    let ts_rule = ExtractRuleSpec {
        name: "tok_s".into(),
        service: "trainer".into(),
        pattern: r"ts=(?P<ts>[0-9.]+)\s+tok=(?P<value>\S+)".into(),
        unit: Some("tok/s".into()),
        direction: Some(MetricDirection::HigherIsBetter),
    };
    let mut out = BTreeMap::new();
    extract_rules_from_log(
        "\x1b[32mts=1700000010.5 tok=420.5\x1b[0m\n\x1bX ts=1700000020.5 tok=not_a_number\n",
        &[&bad_rule, &ts_rule],
        &mut out,
    );
    let tok = out
        .remove("tok_s")
        .expect("tok_s")
        .finalize(1_700_000_000, 30.0, None)
        .expect("finalized");
    assert_eq!(tok.count, 1);
    assert_eq!(tok.first, 420.5);
    assert_eq!(tok.points[0].rel_s, Some(10.5));

    // 3. read_bounded_utf8 truncates oversized files cleanly at the last newline.
    let tmp = tempfile::tempdir().expect("tmpdir");
    let log_file = tmp.path().join("bounded.log");
    fs::write(&log_file, "line1=1.0\nline2=2.0\nline3=999999.0\n").expect("write");
    let truncated = read_bounded_utf8(&log_file, 24).expect("read bounded");
    assert_eq!(truncated, "line1=1.0\nline2=2.0\n");

    // 4. End-to-end load + materialize_wire_rows_for_export with resume attempt logs,
    //    sidecar precedence over extract, redacted extract pattern, and custom service_logs path.
    let root = tmp.path().join("proj");
    let job_root = root.join(".hpc-compose/77");
    let attempt_logs = job_root.join("attempts/2/logs");
    fs::create_dir_all(&attempt_logs).expect("attempt logs");
    fs::write(
        job_root.join("app_metrics.jsonl"),
        "{\"ts\":1700000005.0,\"metric\":\"loss\",\"value\":1.5}\n",
    )
    .expect("sidecar");
    fs::write(
        attempt_logs.join("trainer.log"),
        "2026-12-15T10:00:10Z loss=999.0 throughput=88.5\n",
    )
    .expect("trainer log");

    let custom_log_dir = root.join("custom-logs");
    fs::create_dir_all(&custom_log_dir).expect("custom logs");
    fs::write(custom_log_dir.join("eval.log"), "step=1 score=0.92\n").expect("eval log");

    let mut rec = sample_record(
        &root,
        "77",
        Some(
            "name: train\nx-slurm:\n  extract:\n    - name: loss\n      service: trainer\n      pattern: 'loss=([0-9.]+)'\n    - name: redacted_rule\n      service: trainer\n      pattern: '<redacted>'\n    - name: throughput\n      service: trainer\n      pattern: 'throughput=([0-9.]+)'\n    - name: score\n      service: eval\n      pattern: 'step=(?P<step>\\d+)\\s+score=([0-9.]+)'\n    - name: missing_svc_metric\n      service: absent\n      pattern: 'x=([0-9.]+)'\nservices:\n  trainer:\n    image: busybox\n  eval:\n    image: busybox\n"
                .to_string(),
        ),
    );
    // Point trainer to default logs path so resolve_service_log_path rebases into attempts/2/logs.
    rec.service_logs
        .insert("trainer".into(), job_root.join("logs/trainer.log"));
    let rows = materialize_wire_rows_for_export(&rec, None);
    let names: BTreeSet<&str> = rows.iter().filter_map(|r| r.metric.as_deref()).collect();
    assert!(names.contains("loss"));
    assert!(names.contains("throughput"));
    assert!(!names.contains("redacted_rule"));
    assert!(!names.contains("missing_svc_metric"));
    // Sidecar `loss` (1.5) took precedence over log-extracted `loss` (999.0).
    let loss_vals: Vec<f64> = rows
        .iter()
        .filter(|r| r.metric.as_deref() == Some("loss"))
        .map(|r| r.value)
        .collect();
    assert_eq!(loss_vals, vec![1.5]);

    // Custom non-default log dir via service_logs is also resolved directly.
    let mut custom_rec = sample_record(
        &root,
        "78",
        Some(
            "name: eval\nx-slurm:\n  extract:\n    - name: score\n      service: eval\n      pattern: 'step=(?P<step>\\d+)\\s+score=([0-9.]+)'\nservices:\n  eval:\n    image: busybox\n"
                .to_string(),
        ),
    );
    custom_rec
        .service_logs
        .insert("eval".into(), custom_log_dir.join("eval.log"));
    let loaded = load_app_metrics_for_record(&custom_rec, 1_700_000_000, 30.0, None, None);
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].name, "score");
    assert_eq!(loaded[0].first, 0.92);
}
