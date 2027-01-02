use std::fs;

use super::super::gpu_attribution::CapturedStepMap;
use super::super::jsonl_tail::{
    JSONL_BOUNDED_TAIL_CHUNKS, JSONL_TAIL_CHUNK_SIZE, TailReadBudget, latest_ordered_jsonl_group,
    ordered_jsonl_group_for_timestamp,
};
use super::super::sampler::{
    gpu_device_from_row, load_gpu_processes_for_timestamp, load_gpu_snapshot,
    load_latest_gpu_devices, load_sampler_snapshot, load_slurm_sampler_snapshot,
    summarize_gpu_nodes,
};
use super::super::sstat::is_numbered_step;
use super::super::*;
use crate::job::analytics::{find_tres_value, parse_tres_map};
use crate::job::sampler_protocol::{
    GpuDeviceSampleRow, MetricReading, SlurmSampleRow, step_from_slurm_sample_row,
};

#[test]
fn sampler_helpers_cover_latest_rows_and_missing_files() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = load_sampler_snapshot(&tmpdir.path().join("missing"), None);
    assert!(missing.sampler.is_none());
    assert!(missing.notes.is_empty());

    let metrics_dir = tmpdir.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
            metrics_dir.join("meta.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "interval_seconds": 5,
                "collectors": [
                    {"name": "gpu", "enabled": true, "available": true, "note": "nvidia-smi", "last_sampled_at": "2026-04-10T10:00:00Z"},
                    {"name": "slurm", "enabled": true, "available": true, "note": null, "last_sampled_at": "2026-04-10T10:00:00Z"}
                ]
            }))
            .expect("meta json"),
        )
        .expect("write meta");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "\n",
                "{\"sampled_at\":\"2026-04-10T09:59:00Z\",\"index\":\"0\",\"uuid\":\"gpu-old\",\"name\":\"A100\",\"utilization_gpu\":\"10\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"0\",\"uuid\":\"gpu-new-0\",\"name\":\"A100\",\"utilization_gpu\":\"80\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"1\",\"uuid\":\"gpu-new-1\",\"name\":\"A100\",\"utilization_gpu\":\"75\"}\n"
            ),
        )
        .expect("write gpu");
    fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T09:59:00Z\",\"gpu_uuid\":\"gpu-old\",\"pid\":\"1\",\"process_name\":\"old\",\"used_memory_mib\":\"64\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-new-0\",\"pid\":\"42\",\"process_name\":\"python\",\"used_memory_mib\":\"512\"}\n"
            ),
        )
        .expect("write gpu processes");
    fs::write(
            metrics_dir.join("slurm.jsonl"),
            concat!(
                "\n",
                "{\"sampled_at\":\"2026-04-10T09:59:00Z\",\"step_id\":\"123.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:01\",\"alloc_tres\":\"cpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:01\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:02\",\"alloc_tres\":\"cpu=1,gres/gpu:tesla=2\",\"tres_usage_in_ave\":\"cpu=00:00:02,gres/gpuutil:tesla=80\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.1\",\"ntasks\":\"2\",\"ave_cpu\":\"00:00:03\",\"alloc_tres\":\"cpu=2\",\"tres_usage_in_ave\":\"cpu=00:00:03\"}\n"
            ),
        )
        .expect("write slurm");

    let loaded = load_sampler_snapshot(&metrics_dir, None);
    let sampler = loaded.sampler.expect("sampler");
    assert_eq!(sampler.interval_seconds, 5);
    assert!(loaded.notes.iter().any(|note| note.contains("nvidia-smi")));
    let gpu = sampler.gpu.expect("gpu snapshot");
    assert_eq!(gpu.sampled_at, "2026-04-10T10:00:00Z");
    assert_eq!(gpu.gpus.len(), 2);
    assert_eq!(gpu.gpus[0].node, None);
    assert_eq!(gpu.nodes.len(), 1);
    assert_eq!(gpu.nodes[0].node, None);
    assert_eq!(gpu.nodes[0].gpu_count, 2);
    assert_eq!(gpu.nodes[0].avg_utilization_gpu, Some(77.5));
    assert_eq!(gpu.processes.len(), 1);
    let slurm = sampler.slurm.expect("slurm snapshot");
    assert_eq!(slurm.sampled_at, "2026-04-10T10:00:00Z");
    assert_eq!(slurm.steps.len(), 2);
}

#[test]
fn bounded_tail_reads_report_an_oversized_group_as_absent_instead_of_cut() {
    use std::fmt::Write as _;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("gpu.jsonl");
    let mut rows = String::new();
    for index in 0..10 {
        writeln!(
            rows,
            r#"{{"sampled_at":"2026-04-10T09:59:00Z","index":"{index}","uuid":"gpu-old-{index}"}}"#
        )
        .expect("write old row");
    }
    // One timestamp group larger than the whole bounded budget.
    let budget_bytes = JSONL_BOUNDED_TAIL_CHUNKS as u64 * JSONL_TAIL_CHUNK_SIZE;
    let mut group_rows = 0;
    while (rows.len() as u64) < budget_bytes + JSONL_TAIL_CHUNK_SIZE {
        writeln!(
                rows,
                r#"{{"sampled_at":"2026-04-10T10:00:00Z","index":"{group_rows}","uuid":"gpu-new-{group_rows}"}}"#
            )
            .expect("write new row");
        group_rows += 1;
    }
    fs::write(&path, &rows).expect("write gpu");

    let (whole, _) = latest_ordered_jsonl_group(&path, TailReadBudget::WholeFile).expect("whole");
    assert_eq!(whole.len(), group_rows);
    assert_eq!(
        whole[0].error_line_number(&path),
        11,
        "numbered from the start of the file"
    );
    let (bounded, _) = latest_ordered_jsonl_group(&path, TailReadBudget::Bounded).expect("bounded");
    assert!(bounded.is_empty(), "a group that does not fit is not cut");

    // A group that fits is returned whole, numbered from the tail start.
    writeln!(
        rows,
        r#"{{"sampled_at":"2026-04-10T10:00:05Z","index":"0","uuid":"gpu-new-0"}}"#
    )
    .expect("write newest row");
    fs::write(&path, &rows).expect("write gpu");
    let (bounded, _) = latest_ordered_jsonl_group(&path, TailReadBudget::Bounded).expect("bounded");
    assert_eq!(bounded.len(), 1);
    assert_eq!(bounded[0].sampled_at, "2026-04-10T10:00:05Z");
    assert!(bounded[0].error_line_number(&path) < group_rows);

    // A timestamp whose group lies before the budget is not searched for
    // beyond it.
    let (missing, _) =
        ordered_jsonl_group_for_timestamp(&path, "2026-04-10T09:59:00Z", TailReadBudget::Bounded)
            .expect("bounded lookup");
    assert!(missing.is_empty());
    let (found, _) =
        ordered_jsonl_group_for_timestamp(&path, "2026-04-10T09:59:00Z", TailReadBudget::WholeFile)
            .expect("whole lookup");
    assert_eq!(found.len(), 10);
}

/// Two sampler ticks in the same second share one `sampled_at`. These are
/// the rows the local dev cluster recorded for a two-GPU node whose last
/// periodic tick and final tick both carried 19:02:09.
#[test]
fn gpu_snapshot_counts_each_device_once_when_two_ticks_share_a_second() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmpdir.path();
    let device_row = |sampled_at: &str, index: u32, utilization: u32, memory: u32| {
        format!(
            r#"{{"sampled_at":"{sampled_at}","node":"node2","collector":"nvidia-smi","vendor":"nvidia","device_kind":"physical","index":"{index}","uuid":"GPU-SIMULATED-node2-{index}","name":"hpc-compose simulated GPU","utilization_gpu":"{utilization}","memory_used_mib":"{memory}","memory_total_mib":"16384"}}"#
        )
    };
    let gpu_rows = [
        device_row("2026-12-08T19:02:07Z", 0, 85, 6144),
        device_row("2026-12-08T19:02:07Z", 1, 0, 0),
        device_row("2026-12-08T19:02:09Z", 0, 85, 6144),
        device_row("2026-12-08T19:02:09Z", 1, 0, 0),
        device_row("2026-12-08T19:02:09Z", 0, 0, 0),
        device_row("2026-12-08T19:02:09Z", 1, 0, 0),
    ]
    .join("\n");
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows + "\n").expect("write gpu");
    let process_row = |memory: u32| {
        format!(
            r#"{{"sampled_at":"2026-12-08T19:02:09Z","node":"node2","collector":"nvidia-smi","gpu_uuid":"GPU-SIMULATED-node2-0","pid":"544","process_name":"/usr/bin/dash","used_memory_mib":"{memory}"}}"#
        )
    };
    fs::write(
        metrics_dir.join("gpu_processes.jsonl"),
        format!("{}\n{}\n", process_row(6144), process_row(4096)),
    )
    .expect("write gpu processes");

    let mut skipped = 0usize;
    let snapshot = load_gpu_snapshot(
        metrics_dir,
        None,
        TailReadBudget::WholeFile,
        None,
        &mut skipped,
    )
    .expect("gpu snapshot")
    .expect("rows");

    assert_eq!(snapshot.sampled_at, "2026-12-08T19:02:09Z");
    let devices = snapshot
        .gpus
        .iter()
        .map(|device| (device.index.as_deref(), device.utilization_gpu.as_deref()))
        .collect::<Vec<_>>();
    assert_eq!(
        devices,
        [(Some("0"), Some("0")), (Some("1"), Some("0"))],
        "each device once, with the values of the later tick"
    );
    assert_eq!(snapshot.nodes.len(), 1);
    assert_eq!(snapshot.nodes[0].gpu_count, 2);
    assert_eq!(snapshot.nodes[0].memory_total_mib, Some(32768));
    assert_eq!(snapshot.processes.len(), 1, "the process once as well");
    assert_eq!(
        snapshot.processes[0].used_memory_mib.as_deref(),
        Some("4096")
    );
}

#[test]
fn sampler_jsonl_loaders_read_complete_latest_tail_group() {
    use std::fmt::Write as _;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmpdir.path();
    let old_sampled_at = "2026-04-10T09:59:00Z";
    let latest_sampled_at = "2026-04-10T10:00:00Z";

    let mut gpu_rows = String::new();
    for index in 0..1_500 {
        writeln!(
                gpu_rows,
                r#"{{"sampled_at":"{old_sampled_at}","index":"{index}","uuid":"gpu-old-{index}","name":"A100","utilization_gpu":"10"}}"#
            )
            .expect("write old gpu row");
    }
    for index in 0..900 {
        writeln!(
                gpu_rows,
                r#"{{"sampled_at":"{latest_sampled_at}","index":"{index}","uuid":"gpu-new-{index}","name":"A100","utilization_gpu":"80"}}"#
            )
            .expect("write latest gpu row");
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_rows).expect("write gpu");

    let mut skipped = 0usize;
    let (sampled_at, devices) = load_latest_gpu_devices(
        &metrics_dir.join("gpu.jsonl"),
        TailReadBudget::WholeFile,
        &mut skipped,
    )
    .expect("gpu")
    .expect("rows");
    assert_eq!(sampled_at, latest_sampled_at);
    assert_eq!(devices.len(), 900);
    assert_eq!(devices[0].uuid.as_deref(), Some("gpu-new-0"));
    assert_eq!(devices[899].uuid.as_deref(), Some("gpu-new-899"));

    let mut process_rows = String::new();
    for index in 0..1_000 {
        writeln!(
                process_rows,
                r#"{{"sampled_at":"{old_sampled_at}","gpu_uuid":"gpu-old-{index}","pid":"{index}","process_name":"old","used_memory_mib":"64"}}"#
            )
            .expect("write old process row");
    }
    for index in 0..700 {
        writeln!(
                process_rows,
                r#"{{"sampled_at":"{latest_sampled_at}","gpu_uuid":"gpu-new-{index}","pid":"{index}","process_name":"python","used_memory_mib":"512"}}"#
            )
            .expect("write latest process row");
    }
    fs::write(metrics_dir.join("gpu_processes.jsonl"), process_rows).expect("write gpu processes");
    let mut empty_steps = CapturedStepMap::default();
    let mut skipped = 0usize;
    let processes = load_gpu_processes_for_timestamp(
        &metrics_dir.join("gpu_processes.jsonl"),
        latest_sampled_at,
        None,
        &mut empty_steps,
        TailReadBudget::WholeFile,
        None,
        &mut skipped,
    )
    .expect("processes");
    assert_eq!(processes.len(), 700);
    assert_eq!(processes[0].gpu_uuid.as_deref(), Some("gpu-new-0"));
    assert_eq!(processes[699].gpu_uuid.as_deref(), Some("gpu-new-699"));

    let mut slurm_rows = String::new();
    for index in 0..1_500 {
        writeln!(
                slurm_rows,
                r#"{{"sampled_at":"{old_sampled_at}","step_id":"123.{index}","ntasks":"1","ave_cpu":"00:00:01","alloc_tres":"cpu=1","tres_usage_in_ave":"cpu=00:00:01"}}"#
            )
            .expect("write old slurm row");
    }
    for index in 0..800 {
        writeln!(
                slurm_rows,
                r#"{{"sampled_at":"{latest_sampled_at}","step_id":"123.{index}","ntasks":"2","ave_cpu":"00:00:02","alloc_tres":"cpu=2","tres_usage_in_ave":"cpu=00:00:02"}}"#
            )
            .expect("write latest slurm row");
    }
    fs::write(metrics_dir.join("slurm.jsonl"), slurm_rows).expect("write slurm");
    let slurm = load_slurm_sampler_snapshot(metrics_dir, TailReadBudget::WholeFile, &mut skipped)
        .expect("slurm")
        .expect("rows");
    assert_eq!(slurm.sampled_at, latest_sampled_at);
    assert_eq!(slurm.steps.len(), 800);
    assert_eq!(slurm.steps[0].step_id, "123.0");
    assert_eq!(slurm.steps[799].step_id, "123.799");
}

#[test]
fn stats_parser_helpers_cover_error_and_prefix_paths() {
    let mut tres =
        parse_tres_map(" , cpu=1, gres/gpu:zeta=7, cpu=4, gres/gpu:alpha=2, ").expect("tres");
    assert_eq!(tres.get("cpu").map(String::as_str), Some("4"));
    assert_eq!(find_tres_value(&tres, "gres/gpu").as_deref(), Some("2"));
    tres.insert("gres/gpu".to_string(), "3".to_string());
    assert_eq!(find_tres_value(&tres, "gres/gpu").as_deref(), Some("3"));
    tres.remove("gres/gpu");
    assert_eq!(find_tres_value(&tres, "gres/gpu").as_deref(), Some("2"));
    assert!(!is_numbered_step("123", "123.batch"));
    assert!(is_numbered_step("123", "123.0"));

    let parsed = parse_tres_map(" , cpu=1 ,, gres/gpumem:tesla=8192M ").expect("tres");
    assert_eq!(parsed.get("cpu").map(String::as_str), Some("1"));
    assert_eq!(
        parse_tres_map(" cpu=1, broken-entry ")
            .expect_err("invalid tres")
            .to_string(),
        "invalid TRES entry 'broken-entry'"
    );

    let row = SlurmSampleRow {
        sampled_at: "2026-04-10T10:00:00Z".into(),
        step_id: Some("123.0".into()),
        ntasks: None,
        ave_cpu: None,
        ave_rss: None,
        max_rss: None,
        alloc_tres: Some("gres/gpu:tesla=2".into()),
        tres_usage_in_ave: Some("gres/gpumem:tesla=8192M".into()),
    };
    let step = step_from_slurm_sample_row(row).expect("step");
    assert_eq!(step.gpu_count.as_deref(), Some("2"));
    assert_eq!(step.gpu_mem.as_deref(), Some("8192M"));

    let device = gpu_device_from_row(
            serde_json::from_str::<GpuDeviceSampleRow>(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"node01","rank":"7","local_rank":"3","service":"trainer","collector":"nvidia-smi","index":"0","memory_used_mib":"1024","memory_total_mib":"8192"}"#,
            )
            .expect("gpu row"),
        );
    assert_eq!(device.node.as_deref(), Some("node01"));
    assert_eq!(device.rank.as_deref(), Some("7"));
    assert_eq!(device.local_rank.as_deref(), Some("3"));
    assert_eq!(device.service.as_deref(), Some("trainer"));
    assert_eq!(device.collector.as_deref(), Some("nvidia-smi"));
    assert!(
        step_from_slurm_sample_row(SlurmSampleRow {
            sampled_at: "2026-04-10T10:00:00Z".into(),
            step_id: None,
            ntasks: None,
            ave_cpu: None,
            ave_rss: None,
            max_rss: None,
            alloc_tres: None,
            tres_usage_in_ave: None,
        })
        .expect_err("missing step id")
        .to_string()
        .contains("missing required field 'step_id'")
    );

    let false_bin = ["/usr/bin/false", "/bin/false"]
        .into_iter()
        .find(|path| Path::new(path).exists())
        .unwrap_or("false");
    let sstat_err = probe_step_stats("123", false_bin).expect_err("sstat failure");
    assert!(sstat_err.to_string().contains("sstat failed for job 123"));
}

#[test]
fn summarize_gpu_nodes_deduplicates_mig_slices_and_keeps_power_on_physical_board() {
    let physical = GpuDeviceSample {
        node: Some("gpu01".into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        vendor: Some("nvidia".into()),
        device_kind: Some("physical".into()),
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: Some("0".into()),
        uuid: Some("GPU-0".into()),
        name: Some("NVIDIA A100-SXM4-80GB".into()),
        utilization_gpu: Some("55".into()),
        utilization_memory: None,
        memory_used_mib: Some("30000".into()),
        memory_total_mib: Some("81920".into()),
        temperature_c: Some("50".into()),
        power_draw_w: Some("240.0".into()),
        power_limit_w: Some("400.0".into()),
    };
    let mig = |idx: &str, uuid: &str| GpuDeviceSample {
        node: Some("gpu01".into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        vendor: Some("nvidia".into()),
        device_kind: Some("mig".into()),
        parent_uuid: Some("GPU-0".into()),
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: Some("3g.40gb".into()),
        index: Some(idx.into()),
        uuid: Some(uuid.into()),
        name: Some("NVIDIA A100-SXM4-80GB (MIG 3g.40gb)".into()),
        utilization_gpu: None,
        utilization_memory: None,
        memory_used_mib: None,
        memory_total_mib: None,
        temperature_c: None,
        power_draw_w: Some("240.0".into()),
        power_limit_w: Some("400.0".into()),
    };
    let devices = vec![physical, mig("0:0", "MIG-0"), mig("0:1", "MIG-1")];
    let nodes = summarize_gpu_nodes(&devices);
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].gpu_count, 2);
    // Physical power is never multiplied by MIG slices.
    assert_eq!(nodes[0].power_draw_w, Some(240.0));
    assert_eq!(nodes[0].power_limit_w, Some(400.0));
    // When MIG rows carry null compute/memory, physical values are retained rather than dropped.
    assert_eq!(nodes[0].avg_utilization_gpu, Some(55.0));
    assert_eq!(nodes[0].memory_used_mib, Some(30000));
}

#[test]
fn summarize_gpu_nodes_averages_float_and_percent_utilization_readings() {
    let device = |index: &str, utilization: Option<&str>| GpuDeviceSample {
        node: Some("gpu01".into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        vendor: Some("nvidia".into()),
        device_kind: Some("physical".into()),
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: Some(index.into()),
        uuid: Some(format!("GPU-{index}")),
        name: Some("NVIDIA H100".into()),
        utilization_gpu: utilization.map(str::to_string),
        utilization_memory: None,
        memory_used_mib: None,
        memory_total_mib: None,
        temperature_c: None,
        power_draw_w: None,
        power_limit_w: None,
    };
    let nodes = summarize_gpu_nodes(&[device("0", Some("88.0")), device("1", Some(" 88.5% "))]);
    assert_eq!(nodes.len(), 1);
    assert_eq!(nodes[0].avg_utilization_gpu, Some(88.25));

    // Unparseable, negative, and non-finite readings are skipped rather than averaged.
    let nodes = summarize_gpu_nodes(&[
        device("0", Some("40")),
        device("1", Some("N/A")),
        device("2", Some("-5")),
        device("3", Some("NaN")),
        device("4", Some("inf%")),
        device("5", None),
    ]);
    assert_eq!(nodes[0].avg_utilization_gpu, Some(40.0));
    assert_eq!(nodes[0].gpu_count, 6);

    assert_eq!(
        MetricReading::parse_str(Some("88.5 %")).non_negative(),
        Some(88.5)
    );
    assert_eq!(MetricReading::parse_str(Some("%")).non_negative(), None);
    assert_eq!(MetricReading::parse_str(Some("")).non_negative(), None);
}

#[test]
fn slurm_sampler_snapshot_deduplicates_same_second_step_rows() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(
            tmpdir.path().join("slurm.jsonl"),
            r#"{"sampled_at":"2026-12-15T15:25:15Z","step_id":"13.0","ntasks":"1","ave_cpu":"00:01:38","ave_rss":"100","max_rss":"200","alloc_tres":null,"tres_usage_in_ave":"cpu=00:01:38"}
{"sampled_at":"2026-12-15T15:25:15Z","step_id":"13.1","ntasks":"1","ave_cpu":"00:00:02","ave_rss":"50","max_rss":"60","alloc_tres":null,"tres_usage_in_ave":"cpu=00:00:02"}
{"sampled_at":"2026-12-15T15:25:15Z","step_id":"13.0","ntasks":"1","ave_cpu":"00:01:39","ave_rss":"110","max_rss":"210","alloc_tres":null,"tres_usage_in_ave":"cpu=00:01:39"}
"#,
        )
        .expect("write slurm.jsonl");

    let mut skipped = 0usize;
    let snap = load_slurm_sampler_snapshot(tmpdir.path(), TailReadBudget::WholeFile, &mut skipped)
        .expect("load slurm snapshot")
        .expect("some snapshot");
    assert_eq!(
        snap.steps.len(),
        2,
        "duplicate same-second 13.0 must be deduplicated"
    );
    assert_eq!(snap.steps[0].step_id, "13.0");
    assert_eq!(snap.steps[0].ave_cpu, "00:01:39");
    assert_eq!(snap.steps[1].step_id, "13.1");
}

#[test]
fn decode_ordered_jsonl_suffix_skips_malformed_and_non_utf8_lines_preserving_valid_prior_samples() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmpdir.path();
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
    )
    .expect("meta");
    let mut raw = Vec::new();
    raw.extend_from_slice(
            br#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"77"}"#,
        );
    raw.push(b'\n');
    raw.extend_from_slice(b"{\"sampled_at\":\"2026-04-10T10:00:05Z\",\"broken\":\xff\xfe\n");
    raw.extend_from_slice(b"{\"sampled_at\":\"2026-04-10T10:00:10Z\",\"truncated\":");
    fs::write(metrics_dir.join("gpu.jsonl"), &raw).expect("gpu");

    let outcome = load_sampler_snapshot(metrics_dir, None);
    let gpu = outcome
        .sampler
        .expect("sampler")
        .gpu
        .expect("valid prior GPU sample must be preserved");
    assert_eq!(gpu.sampled_at, "2026-04-10T10:00:00Z");
    assert_eq!(gpu.gpus.len(), 1);
    assert_eq!(gpu.gpus[0].utilization_gpu.as_deref(), Some("77"));
    assert!(
        outcome
            .notes
            .iter()
            .any(|note| note.contains("skipped 2 malformed GPU sampler row(s)")),
        "expected skipped-row note: {:?}",
        outcome.notes
    );
}
