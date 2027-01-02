use std::collections::BTreeMap;
use std::fs;

use super::super::gpu_attribution::{
    CapturedStepMap, CgroupJobRef, GpuAttributionContext, captured_step_map_from_lines,
    inherit_device_attribution, load_step_map, parse_cgroup_job_step, parse_cgroup_step,
    probe_job_sluid_live, resolve_scontrol_bin,
};
use super::super::jsonl_tail::{
    JSONL_TAIL_CHUNK_SIZE, TailReadBudget, ordered_jsonl_group_for_timestamp,
};
use super::super::sampler::{load_gpu_processes_for_timestamp, load_sampler_snapshot};
use super::super::*;
use crate::job::model::SubmissionRecord;
use crate::job::runtime_state::ServiceRuntimeStateFile;
use crate::job::scheduler::SchedulerOptions;
use crate::job::telemetry::metrics_dir_for_record_bounded;

#[test]
fn cgroup_step_parser_covers_v1_v2_and_unrecognized_layouts() {
    // cgroup v2 (unified): slurmstepd scope layout.
    assert_eq!(
        parse_cgroup_step("0::/system.slice/slurmstepd.scope/job_123/step_7/user/task_0"),
        Some(("123".to_string(), "7".to_string()))
    );
    // cgroup v1: multiple controller lines condensed with ';' by the
    // sampler; only the slurm hierarchy carries the job/step path.
    assert_eq!(
        parse_cgroup_step(concat!(
            "12:pids:/user.slice;",
            "11:cpuset:/;",
            "10:devices:/slurm/uid_1000/job_456/step_2/task_3;",
            "1:name=systemd:/system.slice/slurmd.service"
        )),
        Some(("456".to_string(), "2".to_string()))
    );
    // Special step names (batch/extern) parse but never resolve to a
    // service because squeue step ids for them are non-numeric too.
    assert_eq!(
        parse_cgroup_step("0::/system.slice/slurmstepd.scope/job_123/step_extern"),
        Some(("123".to_string(), "extern".to_string()))
    );
    // Unrecognized layouts (non-cgroup proctrack, plain host cgroups,
    // malformed captures) must return None -> fields stay null.
    assert_eq!(parse_cgroup_step("0::/user.slice/user-1000.slice"), None);
    assert_eq!(parse_cgroup_step("0::/system.slice/job_abc/step_1"), None);
    assert_eq!(parse_cgroup_step("garbage-without-colons"), None);
    assert_eq!(parse_cgroup_step(""), None);
    // job_ with no following step_ component.
    assert_eq!(
        parse_cgroup_step("0::/system.slice/slurmstepd.scope/job_123"),
        None
    );
}

#[test]
fn gpu_attribution_resolver_maps_steps_to_services_and_nulls_the_rest() {
    let context = GpuAttributionContext::new(
        "123",
        &[
            ("hpc-compose:trainer", "trainer", true),
            ("hpc-compose:sidecar", "sidecar", false),
        ],
    );
    let mut step_names = BTreeMap::new();
    step_names.insert("123.0".to_string(), "hpc-compose:trainer".to_string());
    step_names.insert("123.1".to_string(), "hpc-compose:sidecar".to_string());
    // The sampler's own srun fanout steps carry the launched command as
    // their step name; falling through to null is intended.
    step_names.insert("123.2".to_string(), "bash".to_string());
    step_names.insert("123.batch".to_string(), "hpc-job".to_string());

    let cgroup_for_step =
        |step: &str| format!("0::/system.slice/slurmstepd.scope/job_123/step_{step}/user/task_0");
    assert_eq!(
        context.resolve_service(&step_names, Some(&cgroup_for_step("0"))),
        Some(("trainer".to_string(), true))
    );
    assert_eq!(
        context.resolve_service(&step_names, Some(&cgroup_for_step("1"))),
        Some(("sidecar".to_string(), false))
    );
    // Sampler fanout / non-hpc-compose step -> null (intended).
    assert_eq!(
        context.resolve_service(&step_names, Some(&cgroup_for_step("2"))),
        None
    );
    // Step missing from the captured map -> null.
    assert_eq!(
        context.resolve_service(&step_names, Some(&cgroup_for_step("9"))),
        None
    );
    // Foreign job's process visible on a shared node -> null.
    assert_eq!(
        context.resolve_service(
            &step_names,
            Some("0::/system.slice/slurmstepd.scope/job_999/step_0")
        ),
        None
    );
    // No cgroup capture -> null.
    assert_eq!(context.resolve_service(&step_names, None), None);
}

#[test]
fn step_map_loader_is_lenient_and_last_row_wins() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("steps.jsonl");
    assert!(load_step_map(&path).is_empty());
    fs::write(
        &path,
        concat!(
            "{\"sampled_at\":\"t\",\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:a\"}\n",
            "not-json torn tail line\n",
            "{\"sampled_at\":\"t\",\"step_id\":null,\"step_name\":\"orphan\"}\n",
            "{\"sampled_at\":\"t\",\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:b\"}\n"
        ),
    )
    .expect("write steps");
    let map = load_step_map(&path);
    assert_eq!(map.len(), 1);
    assert_eq!(map.get("123.0").map(String::as_str), Some("hpc-compose:b"));
}

#[test]
fn device_inheritance_requires_a_single_unanimous_service_per_uuid() {
    fn device(uuid: &str) -> GpuDeviceSample {
        GpuDeviceSample {
            node: Some("node01".to_string()),
            rank: None,
            local_rank: None,
            service: None,
            collector: None,
            vendor: None,
            device_kind: None,
            parent_uuid: None,
            mig_gi_id: None,
            mig_ci_id: None,
            mig_profile: None,
            index: Some("0".to_string()),
            uuid: Some(uuid.to_string()),
            name: None,
            utilization_gpu: None,
            utilization_memory: None,
            memory_used_mib: None,
            memory_total_mib: None,
            temperature_c: None,
            power_draw_w: None,
            power_limit_w: None,
        }
    }
    fn process(uuid: &str, service: Option<&str>, rank: Option<&str>) -> GpuProcessSample {
        GpuProcessSample {
            node: Some("node01".to_string()),
            rank: rank.map(str::to_string),
            local_rank: rank.map(str::to_string),
            service: service.map(str::to_string),
            collector: None,
            gpu_uuid: Some(uuid.to_string()),
            pid: Some("1".to_string()),
            process_name: Some("python".to_string()),
            used_memory_mib: None,
        }
    }

    let mut devices = vec![
        device("gpu-clean"),      // one attributed process -> inherits
        device("gpu-shared"),     // two services -> stays null
        device("gpu-mixed"),      // attributed + unattributed -> stays null
        device("gpu-idle"),       // no processes -> stays null
        device("gpu-multi-rank"), // one service, two ranks -> service only
    ];
    let processes = vec![
        process("gpu-clean", Some("trainer"), Some("3")),
        process("gpu-shared", Some("trainer"), None),
        process("gpu-shared", Some("sidecar"), None),
        process("gpu-mixed", Some("trainer"), None),
        process("gpu-mixed", None, None),
        process("gpu-multi-rank", Some("trainer"), Some("0")),
        process("gpu-multi-rank", Some("trainer"), Some("1")),
    ];
    inherit_device_attribution(&mut devices, &processes);
    assert_eq!(devices[0].service.as_deref(), Some("trainer"));
    assert_eq!(devices[0].rank.as_deref(), Some("3"));
    assert_eq!(devices[0].local_rank.as_deref(), Some("3"));
    assert_eq!(devices[1].service, None);
    assert_eq!(devices[2].service, None);
    assert_eq!(devices[3].service, None);
    assert_eq!(devices[4].service.as_deref(), Some("trainer"));
    assert_eq!(devices[4].rank, None);
    assert_eq!(devices[4].local_rank, None);
}

#[test]
fn sampler_snapshot_attributes_gpu_rows_through_step_ids() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmpdir.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
            metrics_dir.join("meta.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "interval_seconds": 5,
                "collectors": [
                    {"name": "gpu", "enabled": true, "available": true, "note": null, "last_sampled_at": "2026-04-10T10:00:00Z"}
                ]
            }))
            .expect("meta json"),
        )
        .expect("write meta");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"0\",\"uuid\":\"gpu-a\",\"name\":\"A100\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"index\":\"1\",\"uuid\":\"gpu-b\",\"name\":\"A100\"}\n"
            ),
        )
        .expect("write gpu");
    // gpu-a is used by the distributed trainer step (cgroup v2); gpu-b is
    // shared with a process whose cgroup capture failed -> stays null.
    fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-a\",\"pid\":\"42\",\"process_name\":\"python\",\"used_memory_mib\":\"512\",\"cgroup\":\"0::/system.slice/slurmstepd.scope/job_123/step_0/user/task_1\",\"slurm_procid\":\"1\",\"slurm_localid\":\"1\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-b\",\"pid\":\"43\",\"process_name\":\"python\",\"used_memory_mib\":\"256\",\"cgroup\":\"0::/system.slice/slurmstepd.scope/job_123/step_1/user/task_0\",\"slurm_procid\":\"0\",\"slurm_localid\":\"0\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"gpu_uuid\":\"gpu-b\",\"pid\":\"44\",\"process_name\":\"mystery\",\"used_memory_mib\":\"64\"}\n"
            ),
        )
        .expect("write gpu processes");
    fs::write(
            metrics_dir.join("steps.jsonl"),
            concat!(
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:trainer\"}\n",
                "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"step_id\":\"123.1\",\"step_name\":\"hpc-compose:sidecar\"}\n"
            ),
        )
        .expect("write steps");

    let context = GpuAttributionContext::new(
        "123",
        &[
            ("hpc-compose:trainer", "trainer", true),
            ("hpc-compose:sidecar", "sidecar", false),
        ],
    );
    let loaded = load_sampler_snapshot(&metrics_dir, Some(&context));
    let gpu = loaded.sampler.expect("sampler").gpu.expect("gpu snapshot");

    let trainer_proc = &gpu.processes[0];
    assert_eq!(trainer_proc.service.as_deref(), Some("trainer"));
    // Distributed service -> rank/local_rank surfaced from the live
    // SLURM_PROCID/SLURM_LOCALID environment capture.
    assert_eq!(trainer_proc.rank.as_deref(), Some("1"));
    assert_eq!(trainer_proc.local_rank.as_deref(), Some("1"));
    let sidecar_proc = &gpu.processes[1];
    assert_eq!(sidecar_proc.service.as_deref(), Some("sidecar"));
    // Non-distributed service -> rank stays null even though captured.
    assert_eq!(sidecar_proc.rank, None);
    assert_eq!(sidecar_proc.local_rank, None);
    // No cgroup capture -> null.
    assert_eq!(gpu.processes[2].service, None);

    // Device inheritance: gpu-a is unanimous, gpu-b has an unattributed
    // co-tenant so it stays null (never guess).
    assert_eq!(gpu.gpus[0].service.as_deref(), Some("trainer"));
    assert_eq!(gpu.gpus[0].rank.as_deref(), Some("1"));
    assert_eq!(gpu.gpus[1].service, None);

    // Without attribution inputs everything stays null (legacy behavior).
    let unattributed = load_sampler_snapshot(&metrics_dir, None);
    let gpu = unattributed
        .sampler
        .expect("sampler")
        .gpu
        .expect("gpu snapshot");
    assert!(
        gpu.processes
            .iter()
            .all(|process| process.service.is_none())
    );
    assert!(gpu.gpus.iter().all(|device| device.service.is_none()));
}

#[test]
fn latest_service_gpu_attribution_rolls_up_only_what_the_sampler_measured() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let metrics_dir = root.join(".hpc-compose").join("123").join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "backend": "slurm",
        "kind": "main",
        "job_id": "123",
        "submitted_at": 1,
        "compose_file": root.join("compose.yaml"),
        "submit_dir": root,
        "script_path": root.join("job.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": root.join("batch.out"),
        "service_logs": {}
    }))
    .expect("record");
    assert_eq!(metrics_dir_for_record_bounded(&record, None), metrics_dir);
    let state: ServiceRuntimeStateFile = serde_json::from_value(serde_json::json!({
        "services": [
            {"service_name": "trainer", "step_name": "hpc-compose:trainer"},
            {"service_name": "sidecar", "step_name": "hpc-compose:sidecar"},
            {"service_name": "prep", "step_name": "hpc-compose:prep"}
        ]
    }))
    .expect("runtime state");

    let device = |at: &str, uuid: &str, util: Option<&str>| {
        let row = serde_json::json!({
            "sampled_at": at, "node": "node01", "device_kind": "physical",
            "uuid": uuid, "utilization_gpu": util, "service": null
        });
        format!("{row}\n")
    };
    let old = "2026-04-10T10:00:00Z";
    let new = "2026-04-10T10:00:05Z";
    let gpu_rows = [
        // Only the newest sample counts.
        device(old, "gpu-a", Some("5")),
        device(old, "gpu-b", Some("5")),
        device(new, "gpu-a", Some("90")),
        device(new, "gpu-b", Some("70 %")),
        device(new, "gpu-c", Some("40")),
        device(new, "gpu-d", None),
        device(new, "gpu-e", Some("33")),
    ]
    .concat();
    fs::write(metrics_dir.join("gpu.jsonl"), &gpu_rows).expect("write gpu");
    let process = |uuid: &str, pid: u32, step: Option<u32>| {
        let row = serde_json::json!({
            "sampled_at": new, "node": "node01", "gpu_uuid": uuid, "pid": pid.to_string(),
            "cgroup": step.map(|step| {
                format!("0::/system.slice/slurmstepd.scope/job_123/step_{step}/user/task_0")
            })
        });
        format!("{row}\n")
    };
    let process_rows = [
        process("gpu-a", 42, Some(0)),
        process("gpu-b", 43, Some(0)),
        // gpu-c is shared with a process of unknown origin: it stays
        // unattributed, never guessed.
        process("gpu-c", 44, Some(1)),
        process("gpu-c", 45, None),
        // gpu-d belongs to the sidecar but reported no utilization.
        process("gpu-d", 46, Some(1)),
        // gpu-e has no process row at all.
    ]
    .concat();
    fs::write(metrics_dir.join("gpu_processes.jsonl"), &process_rows).expect("write processes");
    let steps = concat!(
        "{\"step_id\":\"123.0\",\"step_name\":\"hpc-compose:trainer\"}\n",
        "{\"step_id\":\"123.1\",\"step_name\":\"hpc-compose:sidecar\"}\n"
    );
    fs::write(metrics_dir.join("steps.jsonl"), steps).expect("write steps");

    let attribution = latest_service_gpu_attribution(&record, &state);
    assert_eq!(
        attribution,
        BTreeMap::from([
            (
                "sidecar".to_string(),
                ServiceGpuAttribution {
                    gpu_count: 1,
                    gpu_util_pct: None
                }
            ),
            (
                "trainer".to_string(),
                ServiceGpuAttribution {
                    gpu_count: 2,
                    gpu_util_pct: Some(80.0)
                }
            ),
        ]),
        "a service without an attributed device (prep) is absent"
    );

    // The same rollup `stats` reports per device, behind megabytes of
    // older samples that a bounded read never touches.
    let mut long_history = device(old, "gpu-a", Some("5")).repeat(20_000);
    assert!(long_history.len() as u64 > 8 * JSONL_TAIL_CHUNK_SIZE);
    long_history.push_str(&gpu_rows);
    fs::write(metrics_dir.join("gpu.jsonl"), long_history).expect("write long gpu");
    assert_eq!(latest_service_gpu_attribution(&record, &state), attribution);

    // Without the step map no process resolves to a service.
    fs::remove_file(metrics_dir.join("steps.jsonl")).expect("remove steps");
    assert!(latest_service_gpu_attribution(&record, &state).is_empty());
    fs::write(metrics_dir.join("steps.jsonl"), steps).expect("write steps");
    // Without process rows there is nothing to attribute.
    fs::remove_file(metrics_dir.join("gpu_processes.jsonl")).expect("remove processes");
    assert!(latest_service_gpu_attribution(&record, &state).is_empty());
    // Without GPU samples there is nothing at all.
    fs::remove_file(metrics_dir.join("gpu.jsonl")).expect("remove gpu");
    assert!(latest_service_gpu_attribution(&record, &state).is_empty());
}

#[test]
fn slurm_2605_sluid_cgroup_paths_parse_and_resolve_via_step_map_without_guessing() {
    // Slurm 26.05+ cgroup v2 SLUID paths (bare, sluid_-prefixed, job_-prefixed).
    assert_eq!(
        parse_cgroup_job_step(
            "0::/system.slice/slurmstepd.scope/s8FXKTA79XAR00/step_0/user/task_0"
        ),
        Some((
            CgroupJobRef::Sluid("s8FXKTA79XAR00".to_string()),
            "0".to_string()
        ))
    );
    assert_eq!(
        parse_cgroup_job_step(
            "0::/system.slice/slurmstepd.scope/sluid_s8FXKTA79XAR00/step_2/user/task_1"
        ),
        Some((
            CgroupJobRef::Sluid("s8FXKTA79XAR00".to_string()),
            "2".to_string()
        ))
    );
    assert_eq!(
        parse_cgroup_job_step(
            "0::/system.slice/slurmstepd.scope/job_s8FXKTA79XAR00/step_3/user/task_0"
        ),
        Some((
            CgroupJobRef::Sluid("s8FXKTA79XAR00".to_string()),
            "3".to_string()
        ))
    );
    // Slurm 26.05+ cgroup v1 SLUID path.
    assert_eq!(
        parse_cgroup_job_step("10:devices:/slurm/uid_1000/s8FXKTA79XAR00/step_4/task_0"),
        Some((
            CgroupJobRef::Sluid("s8FXKTA79XAR00".to_string()),
            "4".to_string()
        ))
    );
    // Invalid short/non-SLUID names still return None.
    assert_eq!(
        parse_cgroup_job_step("0::/system.slice/job_abc/step_1"),
        None
    );
    assert_eq!(
        parse_cgroup_job_step("0::/system.slice/slurmstepd.scope/short/step_0"),
        None
    );

    let step_map = captured_step_map_from_lines(
            [
                r#"{"sampled_at":"2026-06-01T00:00:00Z","step_id":"555.0","step_name":"hpc-compose:trainer","sluid":"s8FXKTA79XAR00"}"#,
                r#"{"sampled_at":"2026-06-01T00:00:00Z","step_id":"999.0","step_name":"hpc-compose:trainer","sluid":"s9OTHERJOB0001"}"#,
            ]
            .into_iter(),
        );
    let context = GpuAttributionContext::new("555", &[("hpc-compose:trainer", "trainer", true)]);

    // Matching SLUID maps cleanly to `555.0` -> `trainer`.
    assert_eq!(
        context.resolve_service_with_sluids(
            &step_map.step_names,
            &step_map.sluid_to_job_id,
            Some("0::/system.slice/slurmstepd.scope/s8FXKTA79XAR00/step_0/user/task_0")
        ),
        Some(("trainer".to_string(), true))
    );
    // Foreign job SLUID -> None (never guesses).
    assert_eq!(
        context.resolve_service_with_sluids(
            &step_map.step_names,
            &step_map.sluid_to_job_id,
            Some("0::/system.slice/slurmstepd.scope/s9OTHERJOB0001/step_0/user/task_0")
        ),
        None
    );
    // Unknown/unmapped SLUID -> None (never guesses).
    assert_eq!(
        context.resolve_service_with_sluids(
            &step_map.step_names,
            &step_map.sluid_to_job_id,
            Some("0::/system.slice/slurmstepd.scope/s7UNKNOWN00099/step_0/user/task_0")
        ),
        None
    );
    // Legacy numeric job_<digits> path continues to work identically.
    assert_eq!(
        context.resolve_service_with_sluids(
            &step_map.step_names,
            &step_map.sluid_to_job_id,
            Some("0::/system.slice/slurmstepd.scope/job_555/step_0/user/task_0")
        ),
        Some(("trainer".to_string(), true))
    );
}

#[cfg(unix)]
#[test]
fn probe_job_sluid_live_uses_configured_binaries_enforces_timeout_and_skips_offline() {
    use std::os::unix::fs::PermissionsExt;

    let _env_lock = crate::test_support::env_lock()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let scontrol_called = tmpdir.path().join("scontrol.called");
    let scontrol = bin_dir.join("scontrol");
    fs::write(
        &scontrol,
        format!(
            "#!/bin/sh\ntouch '{}'\necho 'JobId=555 SLUID=s8FXKTA79XAR00 JobState=RUNNING'\n",
            scontrol_called.display()
        ),
    )
    .expect("scontrol");
    fs::set_permissions(&scontrol, fs::Permissions::from_mode(0o755)).expect("chmod");
    let sacct = bin_dir.join("sacct");
    fs::write(&sacct, "#!/bin/sh\nexit 1\n").expect("sacct");
    fs::set_permissions(&sacct, fs::Permissions::from_mode(0o755)).expect("chmod");

    let scheduler = SchedulerOptions {
        squeue_bin: bin_dir.join("squeue").display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };
    assert_eq!(
        probe_job_sluid_live("555", &scheduler).as_deref(),
        Some("s8FXKTA79XAR00")
    );
    assert!(scontrol_called.exists());

    // Offline/archive mode must NOT invoke scontrol or sacct even when an
    // unmapped SLUID appears in gpu_processes.jsonl.
    let _ = fs::remove_file(&scontrol_called);
    let archive = tmpdir.path().join("archive");
    let metrics_dir = archive.join(".hpc-compose/555/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[{"name":"gpu","enabled":true,"available":true}]}"#,
    )
    .expect("meta");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"GPU-0","utilization_gpu":"50"}"#,
        )
        .expect("gpu");
    fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            r#"{"sampled_at":"2026-04-10T10:00:00Z","gpu_uuid":"GPU-0","pid":"10","cgroup":"0::/system.slice/slurmstepd.scope/s8FXKTA79XAR00/step_0/user/task_0"}"#,
        )
        .expect("procs");
    let mut record = crate::job::record::tracked_record(
        &archive.join("compose.yaml"),
        "555",
        1_700_000_000,
        "main",
    );
    record.runtime_root = Some(archive.join(".hpc-compose"));
    let opts = StatsOptions {
        scheduler,
        ..StatsOptions::default()
    };
    let _ = build_stats_snapshot_from_record(record, &opts, true).expect("archive stats");
    assert!(
        !scontrol_called.exists(),
        "offline/archive stats must not spawn live scontrol/sacct SLUID probes"
    );
}

#[test]
fn probe_job_sluid_live_falls_back_to_sacct_and_resolves_default_scontrol_and_live_processes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    assert_eq!(
        resolve_scontrol_bin(&SchedulerOptions::default()),
        "scontrol"
    );

    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let scontrol = bin_dir.join("scontrol");
    crate::platform::write_test_script(&scontrol, "#!/bin/sh\nexit 1\n");
    let sacct = bin_dir.join("sacct");
    crate::platform::write_test_script(
        &sacct,
        "#!/bin/sh\nprintf '999|other\\n555|s8FXKTA79XAR00\\n'\n",
    );
    let squeue = bin_dir.join("squeue");
    crate::platform::write_test_script(&squeue, "#!/bin/sh\nexit 0\n");

    let scheduler = SchedulerOptions {
        squeue_bin: squeue.display().to_string(),
        sacct_bin: sacct.display().to_string(),
    };
    // scontrol fails -> falls back to sacct and finds SLUID.
    assert_eq!(
        probe_job_sluid_live("555", &scheduler).as_deref(),
        Some("s8FXKTA79XAR00")
    );
    // Unknown job returns None after both probes.
    assert_eq!(probe_job_sluid_live("404", &scheduler), None);

    // Live load_gpu_processes_for_timestamp triggers probe_job_sluid_live and caches SLUID.
    let procs_path = tmpdir.path().join("gpu_processes.jsonl");
    fs::write(
            &procs_path,
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","gpu_uuid":"GPU-0","pid":"10","process_name":"python","used_memory_mib":"128","cgroup":"0::/system.slice/slurmstepd.scope/s8FXKTA79XAR00/step_0/user/task_0"}"#,
        )
        .expect("procs");
    let mut step_map = CapturedStepMap::default();
    step_map.step_names.insert("555.0".into(), "trainer".into());
    let ctx = GpuAttributionContext {
        job_id: "555".into(),
        services_by_step_name: BTreeMap::from([("trainer".into(), ("trainer".into(), false))]),
        sluid_to_job_id: BTreeMap::new(),
    };
    let mut skipped = 0usize;
    let procs = load_gpu_processes_for_timestamp(
        &procs_path,
        "2026-04-10T10:00:00Z",
        Some(&ctx),
        &mut step_map,
        TailReadBudget::WholeFile,
        Some(&scheduler),
        &mut skipped,
    )
    .expect("live gpu processes");
    assert_eq!(procs.len(), 1);
    assert_eq!(
        step_map
            .sluid_to_job_id
            .get("s8FXKTA79XAR00")
            .map(String::as_str),
        Some("555")
    );

    // Newer sampled_at than newest process row hits monotonic short-circuit and returns empty.
    let older_res = ordered_jsonl_group_for_timestamp(
        &procs_path,
        "2026-04-10T10:05:00Z",
        TailReadBudget::WholeFile,
    )
    .expect("monotonic short-circuit");
    assert!(older_res.0.is_empty());

    // Malformed typed field on matching sampled_at row reports error_line_number.
    let bad_procs = tmpdir.path().join("bad_procs.jsonl");
    fs::write(
        &bad_procs,
        r#"{"sampled_at":"2026-04-10T10:00:00Z","pid":true}"#,
    )
    .unwrap();
    assert!(
        load_gpu_processes_for_timestamp(
            &bad_procs,
            "2026-04-10T10:00:00Z",
            None,
            &mut step_map,
            TailReadBudget::WholeFile,
            None,
            &mut skipped,
        )
        .unwrap_err()
        .to_string()
        .contains("failed to parse")
    );
}
