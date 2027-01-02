use super::*;

#[test]
fn matrix_surfaces_host_confounders_and_evidence_completeness() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let left = local_diff_record(
        tmpdir.path(),
        "201",
        "slurm:\n  nodes: 2\nservices:\n  app:\n    image: app:1\n",
    );
    let right = local_diff_record(
        tmpdir.path(),
        "202",
        "slurm:\n  nodes: 2\nservices:\n  app:\n    image: app:1\n",
    );
    write_local_diff_record(
        &left,
        r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"services":[{"service_name":"app","started_at":1765093600,"finished_at":1765093620,"completed_successfully":true,"last_exit_code":0}]}"#,
    );
    write_local_diff_record(
        &right,
        r#"{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"attempt":1,"is_resume":true,"job_finished_at":1765093630,"services":[{"service_name":"app","started_at":1765093600,"finished_at":1765093620,"completed_successfully":true,"last_exit_code":0}]}"#,
    );

    let left_root = crate::job::record::runtime_job_root_for_record(&left);
    let right_root = crate::job::record::runtime_job_root_for_record(&right);
    std::fs::write(
        left_root.join("host.json"),
        r#"{"schema_version":1,"node_count":2,"nodelist":"node[01-02]","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","driver_version":"550.54","memory_total_mib":81920}]}"#,
    )
    .expect("left host.json");
    std::fs::write(
        right_root.join("host.json"),
        r#"{"schema_version":1,"node_count":2,"nodelist":"node[03-04]","arch":"x86_64","gpus":[{"name":"NVIDIA H100 80GB HBM3","driver_version":"550.54","memory_total_mib":81559}]}"#,
    )
    .expect("right host.json");

    std::fs::create_dir_all(left_root.join("metrics")).expect("left metrics");
    std::fs::create_dir_all(right_root.join("metrics")).expect("right metrics");
    std::fs::write(
        left_root.join("metrics/meta.json"),
        r#"{"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":2,"observed_nodes":2,"degraded":false,"degraded_ticks":0}}]}"#,
    )
    .expect("left meta");
    std::fs::write(
        left_root.join("metrics/coverage.jsonl"),
        "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2,\"degraded\":false}\n",
    )
    .expect("left cov");
    std::fs::write(
        right_root.join("metrics/meta.json"),
        r#"{"interval_seconds":10,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"batch_node","expected_nodes":2,"observed_nodes":1,"degraded":true,"degraded_ticks":2}}]}"#,
    )
    .expect("right meta");
    std::fs::write(
        right_root.join("metrics/coverage.jsonl"),
        "{\"ts\":1765093600,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n{\"ts\":1765093620,\"collector\":\"gpu\",\"scope\":\"batch_node\",\"expected_nodes\":2,\"observed_nodes\":1,\"degraded\":true}\n",
    )
    .expect("right cov");

    let report =
        build_job_matrix_report(&[left.clone(), right.clone()], &SchedulerOptions::default());
    let gpu_model = row_for(&report, "host.gpu_model").expect("host.gpu_model row");
    assert_eq!(gpu_model.section, "host");
    assert_eq!(
        gpu_model.values,
        vec![
            Some("NVIDIA A100-SXM4-80GB".to_string()),
            Some("NVIDIA H100 80GB HBM3".to_string()),
        ]
    );
    assert!(row_for(&report, "host.gpu_driver").is_none());
    assert!(
        report
            .notes
            .iter()
            .any(|n| n.contains("hardware confounder") && n.contains("host.gpu_model")),
        "{:?}",
        report.notes
    );

    let scope = row_for(&report, "gpu.scope").expect("gpu.scope evidence row");
    assert_eq!(scope.section, "evidence");
    assert_eq!(
        scope.values,
        vec![
            Some("allocation".to_string()),
            Some("batch_node".to_string())
        ]
    );
    let attempt = row_for(&report, "attempt_scope").expect("attempt_scope row");
    assert_eq!(
        attempt.values,
        vec![None, Some("attempt 2 of 2 only".to_string())]
    );
    let tail = row_for(&report, "unobserved_tail_s").expect("unobserved_tail_s row");
    assert_eq!(tail.values, vec![None, Some("10".to_string())]);
    // Every surface (plain text, JSON, the comparison report) carries the
    // notes as recorded here, and they name telemetry uptime.
    assert!(
        report
            .notes
            .iter()
            .any(|n| n.starts_with("incomplete telemetry on job(s) ")
                && n.ends_with("; treat integrated metrics on degraded runs as lower bounds")),
        "{:?}",
        report.notes
    );
    assert!(
        report
            .notes
            .iter()
            .any(|n| n == "unequal telemetry uptime across compared runs"),
        "{:?}",
        report.notes
    );
    assert!(
        !report.notes.iter().any(|n| n.contains("coverage")),
        "notes name telemetry uptime, not coverage: {:?}",
        report.notes
    );

    // The numbers behind the evidence rows, one entry per run.
    assert_eq!(report.evidence.len(), 2);
    let (clean, partial) = (&report.evidence[0], &report.evidence[1]);
    assert_eq!(clean.sampler_interval_seconds, Some(10));
    // The clean run ends at its last sample: a known tail of zero (its
    // display row shows no tail), never an unknown one.
    assert_eq!(clean.unobserved_tail_seconds, Some(0));
    assert_eq!(partial.unobserved_tail_seconds, Some(10));
    assert_eq!(
        clean.collectors,
        [JobMatrixCollectorEvidence {
            collector: "gpu".to_string(),
            scope: "allocation".to_string(),
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: false,
            degraded_ticks: clean.collectors[0].degraded_ticks,
        }]
    );
    let gpu = &partial.collectors[0];
    assert_eq!(
        (gpu.scope.as_str(), gpu.expected_nodes, gpu.observed_nodes),
        ("batch_node", 2, 1)
    );
    assert!(gpu.degraded);
    assert!(gpu.degraded_ticks.is_some_and(|ticks| ticks >= 2));
    assert!(
        partial
            .telemetry_uptime_ratio
            .zip(clean.telemetry_uptime_ratio)
            .is_some_and(|(partial, clean)| partial < clean),
        "{:?}",
        report.evidence
    );

    // Pairwise diff also reports host_changes and confounder note.
    let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    assert!(pair.host_changes.iter().any(|c| c.path == "host.gpu_model"));
    assert!(pair.notes.iter().any(|n| n.contains("hardware confounder")));
}

#[test]
fn matrix_nodelist_variation_alone_is_not_flagged_as_hardware_confounder() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let left = local_diff_record(
        tmpdir.path(),
        "301",
        "services:\n  app:\n    image: app:1\n",
    );
    let right = local_diff_record(
        tmpdir.path(),
        "302",
        "services:\n  app:\n    image: app:1\n",
    );
    let left_root = crate::job::record::runtime_job_root_for_record(&left);
    let right_root = crate::job::record::runtime_job_root_for_record(&right);
    std::fs::create_dir_all(&left_root).expect("left root");
    std::fs::create_dir_all(&right_root).expect("right root");
    std::fs::write(
        left_root.join("host.json"),
        r#"{"schema_version":1,"node_count":1,"nodelist":"gpu01","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","memory_total_mib":81920}]}"#,
    )
    .expect("left host");
    std::fs::write(
        right_root.join("host.json"),
        r#"{"schema_version":1,"node_count":1,"nodelist":"gpu02","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","memory_total_mib":81920}]}"#,
    )
    .expect("right host");

    let report = build_job_matrix_report(&[left, right], &SchedulerOptions::default());
    assert!(row_for(&report, "host.nodelist").is_some());
    assert!(row_for(&report, "host.gpu_model").is_none());
    assert!(
        !report
            .notes
            .iter()
            .any(|n| n.contains("hardware confounder")),
        "expected nodelist variation should not flag hardware confounder: {:?}",
        report.notes
    );
}

#[test]
fn matrix_deduplicates_gpus_resource_factor_and_separates_missing_host_facts_from_confounders() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let left = local_diff_record(
        tmpdir.path(),
        "401",
        "slurm:\n  gpus: 1\nservices:\n  app:\n    image: app:1\n",
    );
    let right = local_diff_record(
        tmpdir.path(),
        "402",
        "slurm:\n  gpus: 2\nservices:\n  app:\n    image: app:1\n",
    );
    // Only `left` has host.json; `right` is missing host facts altogether.
    let left_root = crate::job::record::runtime_job_root_for_record(&left);
    std::fs::create_dir_all(&left_root).expect("left root");
    std::fs::write(
        left_root.join("host.json"),
        r#"{"schema_version":1,"node_count":1,"nodelist":"gpu01","arch":"x86_64","gpus":[{"name":"NVIDIA A100-SXM4-80GB","memory_total_mib":81920}]}"#,
    )
    .expect("left host");

    let matrix =
        build_job_matrix_report(&[left.clone(), right.clone()], &SchedulerOptions::default());
    let factor_rows: Vec<&JobMatrixRow> = matrix
        .rows
        .iter()
        .filter(|r| matches!(r.section.as_str(), "resources" | "config"))
        .collect();
    assert_eq!(
        factor_rows.len(),
        1,
        "slurm.gpus must yield 1 factor row: {factor_rows:?}"
    );
    assert_eq!(factor_rows[0].section, "resources");
    assert_eq!(factor_rows[0].path, "slurm.gpus");

    // Missing host facts on right must NOT claim a detected hardware confounder.
    assert!(
        !matrix
            .notes
            .iter()
            .any(|n| n.contains("hardware confounder detected")),
        "missing host facts should not claim confounder: {:?}",
        matrix.notes
    );
    assert!(
        matrix
            .notes
            .iter()
            .any(|n| n.contains("host facts missing") && n.contains("hardware parity unverified")),
        "expected missing host facts note: {:?}",
        matrix.notes
    );

    let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    assert!(
        !pair
            .notes
            .iter()
            .any(|n| n.contains("hardware confounder detected")),
        "pairwise diff should not claim confounder on missing host.json: {:?}",
        pair.notes
    );
    assert!(
        pair.notes
            .iter()
            .any(|n| n.contains("host facts missing") && n.contains("hardware parity unverified")),
        "expected missing host facts note in pairwise diff: {:?}",
        pair.notes
    );
}

#[test]
fn remote_comparison_and_spec_diff_keep_service_placement_leaves_public() {
    let left_yaml = concat!(
        "slurm:\n",
        "  nodes: 4\n",
        "services:\n",
        "  worker:\n",
        "    image: docker://nvcr.io/nvidia/pytorch:24.08-py3\n",
        "    slurm:\n",
        "      placement:\n",
        "        node_range: \"0-1\"\n",
        "        node_count: 2\n",
        "        allow_overlap: false\n",
        "  legacy:\n",
        "    image: ubuntu:24.04\n",
        "    slurm:\n",
        "      placement:\n",
        "        share_with: worker\n",
    );
    let right_yaml = concat!(
        "slurm:\n",
        "  nodes: 4\n",
        "services:\n",
        "  worker:\n",
        "    image: docker://nvcr.io/nvidia/pytorch:24.08-py3\n",
        "    slurm:\n",
        "      placement:\n",
        "        node_range: \"0-2\"\n",
        "        node_count: 3\n",
        "        allow_overlap: true\n",
        "  legacy:\n",
        "    image: ubuntu:24.04\n",
        "    slurm:\n",
        "      placement:\n",
        "        share_with: trainer\n",
    );

    let left_projected = remote_comparison_yaml(left_yaml).expect("left remote yaml");
    let right_projected = remote_comparison_yaml(right_yaml).expect("right remote yaml");
    assert!(
        !left_projected.contains("#private-"),
        "placement leaves must stay public: {left_projected}"
    );
    assert!(
        !right_projected.contains("#private-"),
        "placement leaves must stay public: {right_projected}"
    );

    let report = build_spec_diff_report(
        "501",
        1_700_000_000,
        Path::new("compose.yaml"),
        &left_projected,
        &right_projected,
    )
    .expect("spec diff report");
    let serialized = serde_json::to_string(&report).expect("serialize report");
    assert!(
        !serialized.contains("#private-"),
        "report must not contain hashed placement values: {serialized}"
    );
    assert!(report.config_changes.iter().any(|change| {
        change.path == "services.worker.slurm.placement.node_count"
            && change.left.as_deref() == Some("2")
            && change.right.as_deref() == Some("3")
    }));
    assert!(report.config_changes.iter().any(|change| {
        change.path == "services.worker.slurm.placement.node_range"
            && change.left.as_deref() == Some("0-1")
            && change.right.as_deref() == Some("0-2")
    }));
    assert!(report.config_changes.iter().any(|change| {
        change.path == "services.worker.slurm.placement.allow_overlap"
            && change.left.as_deref() == Some("false")
            && change.right.as_deref() == Some("true")
    }));
    assert!(report.config_changes.iter().any(|change| {
        change.path == "services.legacy.slurm.placement.share_with"
            && change.left.as_deref() == Some("worker")
            && change.right.as_deref() == Some("trainer")
    }));
    assert!(report.resource_changes.iter().any(|change| {
        change.path == "services.worker.slurm.placement"
            && change
                .left
                .as_deref()
                .is_some_and(|v| v.contains("\"node_count\":2"))
            && change
                .right
                .as_deref()
                .is_some_and(|v| v.contains("\"node_count\":3"))
    }));
}

#[test]
fn service_wrap_provenance_uses_basename_only_and_flags_profiler_confounder() {
    let nsys_a = crate::job::provenance::service_wrap_provenance(&[
        "/opt/nvidia/nsight-systems/2025.1/bin/nsys".to_string(),
        "profile".to_string(),
        "--trace=cuda,nvtx".to_string(),
    ]);
    let nsys_b = crate::job::provenance::service_wrap_provenance(&[
        "/opt/nvidia/nsight-systems/2025.1/bin/nsys".to_string(),
        "profile".to_string(),
        "--trace=cuda,nvtx,osrt".to_string(),
    ]);
    assert_eq!(nsys_a.label, "nsys");
    assert!(!nsys_a.label.contains('/'));
    assert_eq!(nsys_a.argv_sha256.len(), 64);
    assert_ne!(nsys_a.argv_sha256, nsys_b.argv_sha256);

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut baseline = local_diff_record(
        tmpdir.path(),
        "101",
        "services:\n  train:\n    image: app:1\n",
    );
    baseline.provenance = Some(JobProvenance {
        tool_version: "0.5.0".into(),
        git: None,
        image_refs: BTreeMap::new(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: BTreeMap::new(),
    });
    let mut profiled = local_diff_record(
        tmpdir.path(),
        "102",
        "services:\n  train:\n    image: app:1\n",
    );
    profiled.provenance = Some(JobProvenance {
        tool_version: "0.5.0".into(),
        git: None,
        image_refs: BTreeMap::new(),
        image_digests: BTreeMap::new(),
        staged_inputs: BTreeMap::new(),
        source_content_hash: None,
        service_wraps: BTreeMap::from([("train".to_string(), nsys_a.clone())]),
    });
    let scheduler = SchedulerOptions {
        squeue_bin: "/definitely/not/squeue".into(),
        sacct_bin: "/definitely/not/sacct".into(),
    };

    let pair = build_job_diff_report(&baseline, &profiled, &scheduler);
    assert!(
        pair.provenance_changes.iter().any(|change| {
            change.path == "provenance.service_wraps.train.label"
                && change.left.is_none()
                && change.right.as_deref() == Some("nsys")
        }),
        "expected label diff: {:?}",
        pair.provenance_changes
    );
    assert!(
        pair.notes.iter().any(|note| {
            note.contains("profiler confounder") && note.contains("provenance.service_wraps.train")
        }),
        "expected profiler confounder note: {:?}",
        pair.notes
    );

    let matrix = build_job_matrix_report(&[baseline, profiled], &scheduler);
    assert!(
        matrix.rows.iter().any(|row| {
            row.section == "provenance"
                && row.path == "provenance.service_wraps.train.label"
                && row.values == vec![None, Some("nsys".to_string())]
        }),
        "expected matrix row: {:?}",
        matrix.rows
    );
    assert!(
        matrix.notes.iter().any(|note| {
            note.contains("profiler confounder") && note.contains("provenance.service_wraps.train")
        }),
        "expected matrix profiler confounder note: {:?}",
        matrix.notes
    );
}

#[test]
fn pairwise_diff_populates_runtime_gpu_energy_and_app_metrics() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let left = local_diff_record(
        tmpdir.path(),
        "201",
        "name: eval-bench\nservices:\n  app:\n    image: app:1\n",
    );
    let right = local_diff_record(
        tmpdir.path(),
        "202",
        "name: eval-bench\nservices:\n  app:\n    image: app:1\n",
    );
    let write_run = |rec: &SubmissionRecord, wall: u64, util: u32, power: u32, acc: f64| {
        let start = 1_765_093_600u64;
        let end = start + wall;
        write_local_diff_record(
            rec,
            &format!(
                r#"{{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"job_started_at":{start},"job_finished_at":{end},"services":[{{"service_name":"app","started_at":{start},"finished_at":{end},"completed_successfully":true,"last_exit_code":0}}]}}"#
            ),
        );
        let root = crate::job::record::runtime_job_root_for_record(rec);
        let metrics = root.join("metrics");
        fs::create_dir_all(&metrics).unwrap();
        fs::write(
            metrics.join("meta.json"),
            r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}}]}"#,
        )
        .unwrap();
        let mut gpu = String::new();
        let mut cov = String::new();
        for step in (0..=wall).step_by(5) {
            let ts = start + step;
            let iso = crate::time_util::format_unix_rfc3339_utc(ts);
            gpu.push_str(&format!(
                r#"{{"sampled_at":"{iso}","node":"n0","index":"0","uuid":"gpu-0","utilization_gpu":"{util}","memory_used_mib":"12000","memory_total_mib":"24564","power_draw_w":"{power}.0"}}"#
            ));
            gpu.push('\n');
            cov.push_str(&format!(
                r#"{{"ts":{ts},"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}}"#
            ));
            cov.push('\n');
        }
        fs::write(metrics.join("gpu.jsonl"), gpu).unwrap();
        fs::write(metrics.join("coverage.jsonl"), cov).unwrap();
        fs::write(
            root.join("app_metrics.jsonl"),
            format!(
                r#"{{"ts":{end},"metric":"lm_eval_acc","value":{acc},"unit":"ratio","direction":"higher_is_better"}}"#
            ) + "\n",
        )
        .unwrap();
    };
    write_run(&left, 200, 80, 300, 0.688);
    write_run(&right, 100, 60, 200, 0.560);

    let report = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    let find_metric = |id: &str| {
        report
            .metric_changes
            .iter()
            .find(|m| m.metric == id)
            .unwrap_or_else(|| panic!("missing metric {id}: {:?}", report.metric_changes))
    };
    let wall = find_metric("wall_seconds");
    assert_eq!(wall.left, Some(200.0));
    assert_eq!(wall.right, Some(100.0));
    assert_eq!(wall.delta, Some(-100.0));
    assert_eq!(wall.delta_pct, Some(-50.0));

    let energy = find_metric("gpu_energy_wh");
    assert!(energy.left.unwrap() > energy.right.unwrap());
    assert!(energy.delta_pct.unwrap() < 0.0);

    let acc = find_metric("app.lm_eval_acc");
    assert!(acc.app_reported);
    assert_eq!(acc.left, Some(0.688));
    assert_eq!(acc.right, Some(0.56));
}

#[test]
fn matrix_notes_respect_complete_allocation_evidence_and_5pp_uptime_tolerance() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let r1 = local_diff_record(
        tmpdir.path(),
        "221",
        "name: port-bench\nservices:\n  app:\n    image: app:1\n",
    );
    let r2 = local_diff_record(
        tmpdir.path(),
        "222",
        "name: port-bench\nservices:\n  app:\n    image: app:1\n",
    );
    // Both runs have a short 3s post-sampler tail (<= 1 sampling interval of 5s):
    // allocation_evidence is Complete, uptime is 97.6% vs 97.3% (0.3 pp apart <= 5 pp).
    for (rec, wall, tail) in [(&r1, 125u64, 3u64), (&r2, 110u64, 3u64)] {
        let start = 1_765_093_600u64;
        let end = start + wall;
        write_local_diff_record(
            rec,
            &format!(
                r#"{{"backend":"local","job_status":"COMPLETED","job_exit_code":0,"job_started_at":{start},"job_finished_at":{end},"services":[{{"service_name":"app","started_at":{start},"finished_at":{end},"completed_successfully":true,"last_exit_code":0}}]}}"#
            ),
        );
        let root = crate::job::record::runtime_job_root_for_record(rec);
        let metrics = root.join("metrics");
        fs::create_dir_all(&metrics).unwrap();
        fs::write(
            metrics.join("meta.json"),
            r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}}]}"#,
        )
        .unwrap();
        let last_sample = wall - tail;
        let mut cov = String::new();
        for step in (0..=last_sample).step_by(5) {
            cov.push_str(&format!(
                r#"{{"ts":{},"collector":"gpu","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}}"#,
                start + step
            ));
            cov.push('\n');
        }
        fs::write(metrics.join("coverage.jsonl"), cov).unwrap();
    }
    let report = build_job_matrix_report(&[r1, r2], &SchedulerOptions::default());
    assert!(
        !report
            .notes
            .iter()
            .any(|n| n.starts_with(INCOMPLETE_TELEMETRY_NOTE_START)),
        "complete runs with 3s tail must not trigger incomplete telemetry alarm: {:?}",
        report.notes
    );
    assert!(
        !report.notes.iter().any(|n| n == UNEQUAL_TELEMETRY_NOTE),
        "runs within 5 pp uptime tolerance must not trigger unequal uptime alarm: {:?}",
        report.notes
    );
}

#[test]
fn diff_warns_on_different_spec_names_or_disjoint_services() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let left = local_diff_record(
        tmpdir.path(),
        "194",
        "name: benchmark-blackout\nservices:\n  driver:\n    image: app:1\n",
    );
    let right = local_diff_record(
        tmpdir.path(),
        "205",
        "name: benchmark-vllm-eval\nservices:\n  vllm:\n    image: vllm:1\n  client:\n    image: python:3.11\n",
    );
    let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    assert!(
        pair.notes.iter().any(|n| {
            n.contains("different projects/specs")
                && n.contains("differences reflect different workloads")
        }),
        "expected non-comparable workload warning: {:?}",
        pair.notes
    );
    let matrix = build_job_matrix_report(&[left, right], &SchedulerOptions::default());
    assert!(
        matrix
            .notes
            .iter()
            .any(|n| n.contains("different projects/specs")),
        "expected non-comparable workload warning in matrix: {:?}",
        matrix.notes
    );
}

#[test]
fn spec_diff_summarizes_redacted_archive_fields_and_preserves_real_changes() {
    let archived_snapshot = concat!(
        "name: bench-eval\n",
        "slurm:\n",
        "  time: \"00:30:00\"\n",
        "  mem: 48G\n",
        "  cache_dir: <redacted-cache-dir>\n",
        "redacted_fingerprints:\n",
        "  services.client.command: <redacted:a1b2c3d4>\n",
        "  services.client.environment: <redacted:11223344>\n",
        "services:\n",
        "  client:\n",
        "    image: python:3.11\n",
    );
    let current_spec = concat!(
        "name: bench-eval\n",
        "slurm:\n",
        "  time: \"01:00:00\"\n",
        "  mem: 48G\n",
        "  cache_dir: /home/user/cache\n",
        "services:\n",
        "  client:\n",
        "    image: python:3.11\n",
        "    command: [python, eval.py]\n",
        "    volumes: [/data:/data:ro]\n",
        "    environment:\n",
        "      LM_EVAL_LIMIT: \"80\"\n",
    );
    let report = build_spec_diff_report(
        "205",
        100,
        Path::new("compose.yaml"),
        archived_snapshot,
        current_spec,
    )
    .expect("spec diff");

    // Only the real slurm.time change appears in config/resource changes.
    assert_eq!(
        report.resource_changes.len(),
        1,
        "{:?}",
        report.resource_changes
    );
    assert_eq!(report.resource_changes[0].path, "slurm.time");
    assert_eq!(
        report.config_changes.len(),
        1,
        "{:?}",
        report.config_changes
    );
    assert_eq!(report.config_changes[0].path, "slurm.time");

    // Redacted archive fields are summarized instead of listed as <missing> -> <redacted>.
    assert!(
        report.redacted_uncomparable_count >= 4,
        "expected redacted count >= 4, got {}: {:?}",
        report.redacted_uncomparable_count,
        report.redacted_uncomparable_paths
    );
    assert!(
        report
            .notes
            .iter()
            .any(|n| n.contains("not comparable (redacted in archive)")),
        "{:?}",
        report.notes
    );
}

#[test]
fn diff_notes_redacted_export_and_differing_script_sha256() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = concat!(
        "name: bench-eval\n",
        "slurm:\n",
        "  cache_dir: <redacted-cache-dir>\n",
        "services:\n",
        "  client:\n",
        "    image: python:3.11\n",
    );
    let mut left = local_diff_record(tmpdir.path(), "201", snapshot);
    let mut right = local_diff_record(tmpdir.path(), "202", snapshot);
    left.script_sha256 = Some("a".repeat(64));
    right.script_sha256 = Some("b".repeat(64));

    let pair = build_job_diff_report(&left, &right, &SchedulerOptions::default());
    assert!(
        pair.notes.iter().any(|n| {
            n.contains("omitted during export") && n.contains("script_sha256 differs")
        }),
        "{:?}",
        pair.notes
    );
    let matrix = build_job_matrix_report(&[left, right], &SchedulerOptions::default());
    assert!(
        matrix.notes.iter().any(|n| {
            n.contains("omitted during export") && n.contains("--factor script_sha256")
        }),
        "{:?}",
        matrix.notes
    );
}

#[test]
fn spec_diff_and_remote_comparison_upgrade_v1_snapshots_to_v2_before_diffing() {
    let v1 = concat!(
        "name: demo\n",
        "x-slurm:\n",
        "  partition: gpu\n",
        "  nodes: 2\n",
        "services:\n",
        "  train:\n",
        "    image: pytorch:2.5\n",
        "    x-slurm:\n",
        "      gpus: 4\n",
    );
    let v2 = concat!(
        "name: demo\n",
        "slurm:\n",
        "  partition: gpu\n",
        "  nodes: 2\n",
        "services:\n",
        "  train:\n",
        "    image: pytorch:2.5\n",
        "    slurm:\n",
        "      gpus: 4\n",
    );
    let diff = build_spec_diff_report_with_options(
        "301",
        1_700_000_000,
        Path::new("/work/compose.yaml"),
        v1,
        v2,
        &SpecDiffOptions::default(),
    )
    .expect("spec diff");
    assert!(
        diff.config_changes.is_empty(),
        "equivalent v1 and v2 snapshots must have zero config changes: {:?}",
        diff.config_changes
    );
    assert!(
        diff.resource_changes.is_empty(),
        "equivalent v1 and v2 snapshots must have zero resource changes: {:?}",
        diff.resource_changes
    );

    let remote_v1 = remote_comparison_yaml(v1).expect("remote v1");
    let remote_v2 = remote_comparison_yaml(v2).expect("remote v2");
    assert_eq!(
        remote_v1, remote_v2,
        "remote comparison YAML must canonicalize v1 snapshots to v2"
    );
}

#[test]
fn matrix_metrics_and_phase_rows_prefix_lower_bounds_and_omit_partial_node_scope() {
    let make_summary = |ev: AllocationEvidence, wh: f64, idle: f64| RunTelemetrySummary {
        observed_seconds: 60.0,
        uncovered_seconds: if ev == AllocationEvidence::Complete {
            0.0
        } else {
            20.0
        },
        coverage_ratio: Some(if ev == AllocationEvidence::Complete {
            1.0
        } else {
            0.75
        }),
        allocation_evidence: Some(ev),
        cpu_util_pct: None,
        gpu_util_pct: None,
        peak_gpu_memory_mib: None,
        peak_fleet_gpu_memory_mib: None,
        idle_gpu_seconds: Some(idle),
        idle_gpu_threshold_pct: 5.0,
        idle_gpu_basis: None,
        gpu_energy_joules: Some(wh * 3600.0),
        gpu_energy_wh: Some(wh),
        gpu_power_mean_w: Some(200.0),
        gpu_power_paired_wall_seconds: Some(60.0),
        gpu_energy_basis: None,
        queue_wait_seconds: None,
        time_to_ready_seconds: None,
        wall_seconds: Some(60),
        parsed_jsonl_lines: 10,
        skipped_jsonl_lines: 0,
        unobserved_tail_seconds: None,
        unobserved_tail_known: true,
        summarized_attempt: None,
        total_attempts: None,
        attempt_scope: None,
    };
    let summaries = vec![
        Some(make_summary(AllocationEvidence::Complete, 10.0, 5.0)),
        Some(make_summary(AllocationEvidence::LowerBound, 8.0, 4.0)),
        Some(make_summary(AllocationEvidence::PartialNodeScope, 6.0, 3.0)),
    ];
    let evidence = vec![
        (AllocationEvidence::Complete, AllocationEvidence::Complete),
        (
            AllocationEvidence::LowerBound,
            AllocationEvidence::LowerBound,
        ),
        (
            AllocationEvidence::PartialNodeScope,
            AllocationEvidence::PartialNodeScope,
        ),
    ];
    let mut rows = Vec::new();
    // Run-level matrix_metrics_rows preserves parseable numeric values for
    // CSV/JSON; human text/markdown renderers qualify cells using
    // `JobMatrixRunEvidence::{gpu_energy_evidence, idle_gpu_evidence}`.
    matrix_metrics_rows(&summaries, &mut rows);
    let energy_row = rows
        .iter()
        .find(|r| r.path == "gpu_energy_wh")
        .expect("gpu_energy_wh row");
    assert_eq!(
        energy_row.values,
        vec![
            Some("10.0000".to_string()),
            Some("8.0000".to_string()),
            Some("6.0000".to_string()),
        ]
    );
    let idle_row = rows
        .iter()
        .find(|r| r.path == "idle_gpu_s")
        .expect("idle_gpu_s row");
    assert_eq!(
        idle_row.values,
        vec![
            Some("5.00".to_string()),
            Some("4.00".to_string()),
            Some("3.00".to_string()),
        ]
    );

    let make_phase_report = |degraded: bool, wh: f64, idle: f64| PhaseTelemetryReport {
        source: crate::job::phases::PhaseSourceKind::Declared,
        sampler_interval_seconds: 5,
        phases: vec![crate::job::phases::PhaseTelemetryRow {
            name: "train".to_string(),
            track: "main".to_string(),
            kind: "declared".to_string(),
            iteration_count: 1,
            expected_count: None,
            start_unix: None,
            end_unix: None,
            not_before_unix: None,
            boundary_uncertainty_seconds: None,
            boundary_energy_uncertainty_wh: None,
            active: false,
            overrun: false,
            too_short: false,
            expect_seconds: None,
            warn_after_seconds: None,
            min_seconds: None,
            expect_idle: Vec::new(),
            duration_seconds: 60.0,
            observed_seconds: if degraded { 40.0 } else { 60.0 },
            uncovered_seconds: if degraded { 20.0 } else { 0.0 },
            coverage_ratio: Some(if degraded { 0.67 } else { 1.0 }),
            degraded_coverage: degraded,
            unobserved: false,
            sub_interval: false,
            cpu_util_pct: None,
            gpu_util_pct: None,
            peak_gpu_memory_mib: None,
            idle_gpu_seconds: Some(idle),
            declared_idle_gpu_seconds: Some(0.0),
            undeclared_idle_gpu_seconds: Some(idle),
            gpu_energy_joules: Some(wh * 3600.0),
            gpu_energy_wh: Some(wh),
            gpu_power_mean_w: Some(200.0),
        }],
        conservation: crate::job::phases::PhaseConservationSummary {
            wall_seconds_total: Some(60),
            main_track_duration_seconds: 60.0,
            unattributed_duration_seconds: 0.0,
            idle_gpu_seconds_total: Some(idle),
            main_track_idle_gpu_seconds: Some(idle),
            declared_idle_gpu_seconds_total: Some(0.0),
            undeclared_idle_gpu_seconds_total: Some(idle),
            unattributed_idle_gpu_seconds: Some(0.0),
            idle_gpu_residual_seconds: Some(0.0),
            gpu_energy_wh_total: Some(wh),
            main_track_gpu_energy_wh: Some(wh),
            unattributed_gpu_energy_wh: Some(0.0),
            withheld_sub_interval_gpu_energy_wh: None,
            partial_coverage_residual_gpu_energy_wh: None,
            conserved_within_tolerance: true,
        },
    };
    let phase_reports = vec![
        Some(make_phase_report(false, 10.0, 5.0)),
        Some(make_phase_report(true, 8.0, 4.0)),
        Some(make_phase_report(false, 6.0, 3.0)),
    ];
    let mut phase_rows = Vec::new();
    matrix_phase_rows(&phase_reports, &evidence, &mut phase_rows);
    let phase_energy = phase_rows
        .iter()
        .find(|r| r.path == "phases.train.gpu_energy_wh")
        .expect("phase energy row");
    assert_eq!(
        phase_energy.values,
        vec![
            Some("10.0000".to_string()),
            Some("≥8.0000".to_string()),
            None
        ]
    );
    let phase_idle = phase_rows
        .iter()
        .find(|r| r.path == "phases.train.undeclared_idle_gpu_seconds")
        .expect("phase idle row");
    assert_eq!(
        phase_idle.values,
        vec![Some("5.00".to_string()), Some("≥4.00".to_string()), None]
    );
}

#[test]
fn cpu_only_short_runs_do_not_emit_false_gpu_undersampling_notes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let write_cpu_run = |job_id: &str, interval: u64, wall_s: u64| {
        let rec = local_diff_record(
            tmpdir.path(),
            job_id,
            "name: cpu-bench\nservices:\n  app:\n    image: python:3.11\n",
        );
        let root = crate::job::record::runtime_job_root_for_record(&rec);
        let metrics = root.join("metrics");
        std::fs::create_dir_all(&metrics).expect("metrics dir");
        let mut cpu_lines = String::new();
        let mut cov_lines = String::new();
        let t0: u64 = 1_765_100_000;
        for step in (0..=wall_s).step_by(interval as usize) {
            let at = format!(
                "2025-12-07T09:{:02}:{:02}Z",
                33 + (20 + step) / 60,
                (20 + step) % 60
            );
            cpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{at}\",\"node\":\"cpu01\",\"cpu_util_pct\":45.0,\"core_count\":8}}\n"
            ));
            cov_lines.push_str(&format!(
                "{{\"sampled_at\":\"{at}\",\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                t0 + step
            ));
        }
        std::fs::write(metrics.join("cpu.jsonl"), cpu_lines).expect("cpu.jsonl");
        std::fs::write(metrics.join("coverage.jsonl"), cov_lines).expect("coverage.jsonl");
        std::fs::write(
            metrics.join("meta.json"),
            format!(
                "{{\"interval_seconds\":{interval},\"collectors\":[{{\"name\":\"cpu\",\"enabled\":true,\"available\":true,\"coverage\":{{\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}}}]}}"
            ),
        )
        .expect("meta.json");
        std::fs::write(
            root.join("state.json"),
            format!(
                "{{\"schema_version\":1,\"job_id\":\"{job_id}\",\"job_started_at\":{t0},\"job_finished_at\":{},\"services\":[]}}",
                t0 + wall_s
            ),
        )
        .expect("state.json");
        rec
    };

    // Short 15s CPU-only runs with 4 samples every 5s (< 11 samples, ratio 5/15 >= 0.15).
    let left = write_cpu_run("81001", 5, 15);
    let right = write_cpu_run("81002", 5, 15);
    let pair =
        build_job_diff_report_with_archive_mode(&left, &right, &SchedulerOptions::default(), true);
    assert!(
        !pair
            .notes
            .iter()
            .any(|n| n.contains("too few telemetry samples") || n.contains("different sampling")),
        "CPU-only runs must not emit GPU undersampling notes in pairwise diff: {:?}",
        pair.notes
    );

    let matrix = build_job_matrix_report_with_archive_mode(
        &[left, right],
        &SchedulerOptions::default(),
        true,
    );
    assert!(
        !matrix
            .notes
            .iter()
            .any(|n| n.contains("too few telemetry samples") || n.contains("different sampling")),
        "CPU-only runs must not emit GPU undersampling notes in matrix diff: {:?}",
        matrix.notes
    );
}

#[test]
fn mixed_interval_precedence_same_interval_single_undersampled_and_multinode_staggered_diff() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let write_gpu_run = |job_id: &str,
                         interval: u64,
                         samples_per_node: u64,
                         nodes: u64,
                         stagger: bool| {
        let rec = local_diff_record(
            tmpdir.path(),
            job_id,
            &format!(
                "name: gpu-bench\nslurm:\n  nodes: {nodes}\nservices:\n  app:\n    image: app:1\n"
            ),
        );
        let root = crate::job::record::runtime_job_root_for_record(&rec);
        let metrics = root.join("metrics");
        std::fs::create_dir_all(&metrics).expect("metrics dir");
        let t0: u64 = 1_765_100_000;
        let wall_s = samples_per_node.saturating_sub(1) * interval;
        let mut gpu_lines = String::new();
        let mut cov_lines = String::new();
        for tick in 0..samples_per_node {
            let base_step = tick * interval;
            let base_at = format!(
                "2025-12-07T09:{:02}:{:02}Z",
                33 + (20 + base_step) / 60,
                (20 + base_step) % 60
            );
            cov_lines.push_str(&format!(
                "{{\"sampled_at\":\"{base_at}\",\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":{nodes},\"observed_nodes\":{nodes},\"degraded\":false}}\n",
                t0 + base_step
            ));
            for node_idx in 0..nodes {
                let step = base_step + if stagger { node_idx } else { 0 };
                let at = format!(
                    "2025-12-07T09:{:02}:{:02}Z",
                    33 + (20 + step) / 60,
                    (20 + step) % 60
                );
                gpu_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{at}\",\"node\":\"gpu-{node_idx:02}\",\"index\":\"0\",\"uuid\":\"GPU-{node_idx}\",\"utilization_gpu\":\"75\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"220.0\",\"power_limit_w\":\"450.0\"}}\n"
                ));
            }
        }
        std::fs::write(metrics.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");
        std::fs::write(metrics.join("coverage.jsonl"), cov_lines).expect("coverage.jsonl");
        std::fs::write(
            metrics.join("meta.json"),
            format!(
                "{{\"interval_seconds\":{interval},\"collectors\":[{{\"name\":\"gpu\",\"enabled\":true,\"available\":true,\"coverage\":{{\"scope\":\"allocation\",\"expected_nodes\":{nodes},\"observed_nodes\":{nodes},\"degraded\":false}}}}]}}"
            ),
        )
        .expect("meta.json");
        std::fs::write(
            root.join("state.json"),
            format!(
                "{{\"schema_version\":1,\"job_id\":\"{job_id}\",\"job_started_at\":{t0},\"job_finished_at\":{},\"services\":[]}}",
                t0 + wall_s
            ),
        )
        .expect("state.json");
        rec
    };

    let fine_5s = write_gpu_run("82001", 5, 27, 1, false);
    let coarse_30s = write_gpu_run("82002", 30, 6, 1, false);
    let short_5s = write_gpu_run("82003", 5, 6, 1, false);
    let staggered_4n = write_gpu_run("82004", 30, 8, 4, true);
    let staggered_4n_b = write_gpu_run("82005", 30, 8, 4, true);

    // 1. Mixed-interval (5s/27 vs 30s/6) emits the different-sampling reason (precedence over undersampling).
    let mixed = build_job_diff_report_with_archive_mode(
        &fine_5s,
        &coarse_30s,
        &SchedulerOptions::default(),
        true,
    );
    assert!(
        mixed.notes.iter().any(|n| n == "measured with different sampling (5s vs 30s): energy and idle time are not comparable"),
        "expected mixed-interval precedence note: {:?}",
        mixed.notes
    );

    // 2. 1 adequate (5s/27) vs 1 undersampled (5s/6) at the same interval emits undersampling note.
    let one_short = build_job_diff_report_with_archive_mode(
        &fine_5s,
        &short_5s,
        &SchedulerOptions::default(),
        true,
    );
    assert!(
        one_short.notes.iter().any(|n| n == "too few telemetry samples (6 samples, every 5s): energy and idle time are not comparable"),
        "expected undersampling note for 1 adequate vs 1 short at same interval: {:?}",
        one_short.notes
    );

    // 3. Multi-node staggered timestamps: 4 nodes × 8 staggered samples => min_per_node = 8 < 11.
    let multi = build_job_matrix_report_with_archive_mode(
        &[staggered_4n, staggered_4n_b],
        &SchedulerOptions::default(),
        true,
    );
    assert_eq!(multi.evidence[0].sample_count, Some(8));
    assert_eq!(multi.evidence[1].sample_count, Some(8));
    assert!(
        multi.notes.iter().any(|n| n == "too few telemetry samples (8 samples, every 30s): energy and idle time are not comparable"),
        "expected staggered 4x8 multi-node undersampling note: {:?}",
        multi.notes
    );
}

#[test]
fn legacy_bare_pyxis_runtime_version_normalizes_to_enroot_without_false_confounder() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let write_host_run = |job_id: &str, backend: &str, version: &str| {
        let rec = local_diff_record(
            tmpdir.path(),
            job_id,
            "name: runtime-compat\nservices:\n  app:\n    image: app:1\n",
        );
        let root = crate::job::record::runtime_job_root_for_record(&rec);
        std::fs::create_dir_all(&root).expect("job root");
        std::fs::write(
            root.join("host.json"),
            format!(
                "{{\"schema_version\":1,\"node_count\":1,\"nodelist\":\"gpu01\",\"arch\":\"x86_64\",\"runtime_backend\":\"{backend}\",\"runtime_version\":\"{version}\",\"gpus\":[{{\"vendor\":\"nvidia\",\"name\":\"NVIDIA H100\",\"driver_version\":\"570.124.06\",\"memory_total_mib\":81920}}]}}"
            ),
        )
        .expect("host.json");
        rec
    };

    // Pre-fix v0.5.2 bare Pyxis `"4.2.0"` vs post-fix `"enroot 4.2.0"` must match identically.
    let legacy = write_host_run("83001", "pyxis", "4.2.0");
    let modern = write_host_run("83002", "pyxis", "enroot 4.2.0");
    let pair = build_job_diff_report_with_archive_mode(
        &legacy,
        &modern,
        &SchedulerOptions::default(),
        true,
    );
    assert!(
        !pair
            .host_changes
            .iter()
            .any(|c| c.path == "host.runtime_version"),
        "legacy bare pyxis runtime_version must normalize to enroot 4.2.0: {:?}",
        pair.host_changes
    );
    let matrix = build_job_matrix_report_with_archive_mode(
        &[legacy.clone(), modern],
        &SchedulerOptions::default(),
        true,
    );
    assert!(
        !matrix.rows.iter().any(|r| r.path == "host.runtime_version"),
        "matrix must not emit host.runtime_version confounder for 4.2.0 vs enroot 4.2.0: {:?}",
        matrix.rows
    );

    // Actual version upgrade (`"4.2.0"` vs `"enroot 4.3.0"`) is still detected cleanly.
    let upgraded = write_host_run("83003", "pyxis", "enroot 4.3.0");
    let upgrade_pair = build_job_diff_report_with_archive_mode(
        &legacy,
        &upgraded,
        &SchedulerOptions::default(),
        true,
    );
    let rt_change = upgrade_pair
        .host_changes
        .iter()
        .find(|c| c.path == "host.runtime_version")
        .expect("version upgrade must still be reported");
    assert_eq!(rt_change.left.as_deref(), Some("enroot 4.2.0"));
    assert_eq!(rt_change.right.as_deref(), Some("enroot 4.3.0"));

    // Non-pyxis backend (apptainer) is never prefixed with "enroot ".
    let apptainer_a = write_host_run("83004", "apptainer", "1.3.4");
    let apptainer_b = write_host_run("83005", "apptainer", "enroot 1.3.4");
    let apptainer_pair = build_job_diff_report_with_archive_mode(
        &apptainer_a,
        &apptainer_b,
        &SchedulerOptions::default(),
        true,
    );
    let app_change = apptainer_pair
        .host_changes
        .iter()
        .find(|c| c.path == "host.runtime_version")
        .expect("apptainer bare version must not gain enroot prefix");
    assert_eq!(app_change.left.as_deref(), Some("1.3.4"));
    assert_eq!(app_change.right.as_deref(), Some("enroot 1.3.4"));
}

#[test]
fn structural_shell_drift_path_classifies_global_service_and_non_structural_paths() {
    for structural in [
        "runtime",
        "runtime.backend",
        "x-runtime.backend",
        "slurm.cache_dir",
        "slurm.scratch",
        "slurm.scratch.base",
        "x-slurm.scratch.mount",
        "services.api",
        "services.api.image",
        "services.api.volumes",
        "services.api.volumes[0]",
        "services.api.working_dir",
        "services.api.prepare.pip",
        "services.api.x-enroot.writable",
    ] {
        assert!(
            is_structural_shell_drift_path(structural, "api"),
            "expected structural drift path: {structural}"
        );
    }
    for non_structural in [
        "slurm.time",
        "services.api.command",
        "services.api.environment.DEBUG",
        "services.other.image",
        "services.api_v2.image",
    ] {
        assert!(
            !is_structural_shell_drift_path(non_structural, "api"),
            "expected non-structural drift path: {non_structural}"
        );
    }
}
