use std::path::Path;

use super::*;
use crate::job::{self, JobEvent, JobEventsQuery, LifecycleStage, ServiceRuntimeStateFile};
use crate::spec::{RuntimeCacheCleanupPolicy, ScratchScope};

fn scratch_plan(root: &Path, scope: ScratchScope, exit_code: i32) -> RuntimePlan {
    let mut service = runtime_service();
    service.working_dir = None;
    service.readiness = None;
    service.volumes.clear();
    service.source = crate::planner::ImageSource::Host;
    service.runtime_image = PathBuf::new();
    service.execution = ExecutionSpec::Exec(vec![
        "/bin/sh".into(),
        "-c".into(),
        format!("echo saved > \"$HPC_COMPOSE_SCRATCH_DIR/payload\"; exit {exit_code}"),
    ]);
    RuntimePlan {
        name: "scratch".into(),
        cache_dir: root.join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            nodes: Some(2),
            scratch: Some(ScratchConfig {
                scope,
                base: root.join("scratch").display().to_string(),
                mount: "/work".into(),
                cleanup: ScratchCleanupPolicy::Always,
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    }
}

struct ObservedRun {
    state: ServiceRuntimeStateFile,
    events: Vec<JobEvent>,
    logs: BTreeMap<String, Vec<String>>,
}

fn run_job(root: &Path, plan: &RuntimePlan, job_id: &str, expected_exit: i32) -> ObservedRun {
    write_fake_scontrol(root);
    // Never consult real scheduler tools, even for a cancelled fixture.
    write_executable(&root.join("squeue"), "#!/bin/sh\nexit 0\n");
    write_executable(&root.join("scancel"), "#!/bin/sh\nexit 1\n");
    // Execute the generated commands, including each per-node script. Skip login
    // profiles so the test's recording tools remain first on PATH.
    write_executable(
        &root.join("srun"),
        r#"#!/usr/bin/env bash
set -eu
fanout=0
while [[ "$1" == --* ]]; do
  if [[ "$1" == --ntasks-per-node=1 ]]; then fanout=1; fi
  if [[ "$1" == --container-mounts=* ]]; then printf '%s\n' "${1#*=}" > "$SLURM_SUBMIT_DIR/mounts"; fi
  shift
done
if [[ "$1" == bash && "$2" == -lc ]]; then shift 2; set -- bash -c "$@"; fi
if [[ "$1" == /bin/sh && "$2" == *.dist-env.sh && "$4" == -lc ]]; then
  set -- "$1" "$2" "$3" -c "$5"
fi
if (( ! fanout )); then exec "$@"; fi
status=0
for node in node01 node02; do
  SLURMD_NODENAME=$node "$@" || status=$?
done
exit "$status"
"#,
    );
    let script_path = root.join("run.sbatch");
    fs::write(&script_path, render_script(plan).unwrap()).unwrap();
    let path = format!("{}:{}", root.display(), std::env::var("PATH").unwrap());
    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(root)
        .env_clear()
        .env("HOME", root)
        .env("USER", "test")
        .env("PATH", path)
        .env("SLURM_JOB_ID", job_id)
        .env("SLURM_JOB_NODELIST", "node01,node02")
        .env("SLURMD_NODENAME", "node01")
        .env("SLURM_SUBMIT_DIR", root)
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .output()
        .expect("run generated script");
    assert_eq!(
        output.status.code(),
        Some(expected_exit),
        "job {job_id}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let record =
        job::build_submission_record(&root.join("compose.yaml"), root, &script_path, plan, job_id)
            .unwrap();
    let state = job::try_load_runtime_state(&record)
        .unwrap()
        .expect("terminal state");
    assert_eq!(state.lifecycle, Some(LifecycleStage::Terminal));
    assert_eq!(state.job_exit_code, Some(expected_exit));
    let report = job::load_job_events_bounded(&record, &JobEventsQuery::default(), None).unwrap();
    assert_eq!(report.skipped_jsonl_lines, 0);
    let events = report.events;
    assert_eq!(events.first().unwrap().kind, "job.started");
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event.seq, (index + 1) as u64);
    }
    let last = events.last().unwrap();
    assert_eq!(last.kind, "job.finished");
    assert_eq!(last.exit_code, Some(expected_exit));
    let status = match expected_exit {
        0 => "COMPLETED",
        143 => "CANCELLED",
        _ => "FAILED",
    };
    assert_eq!(state.job_status.as_deref(), Some(status));
    assert_eq!(last.job_status, state.job_status);
    let logs = job::selected_service_logs(&record, None)
        .unwrap()
        .into_iter()
        .map(|(name, path)| (name, job::tail_lines(&path, 100).unwrap()))
        .collect();
    ObservedRun {
        state,
        events,
        logs,
    }
}

#[test]
fn failed_startup_and_completed_work_reach_the_production_readers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut plan = scratch_plan(root, ScratchScope::Shared, 0);
    write_executable(
        &root.join("mkdir"),
        r#"#!/usr/bin/env bash
if [[ "${!#}" == */scratch/7100 ]]; then exit 31; fi
exec /bin/mkdir "$@"
"#,
    );
    write_executable(
        &root.join("rm"),
        "#!/bin/sh\nprintf '%s\\n' \"$@\" >> \"$SLURM_SUBMIT_DIR/removed\"\n",
    );
    let bootstrap = run_job(root, &plan, "7100", 31);
    assert!(bootstrap.state.services.is_empty());
    assert_eq!(bootstrap.events.len(), 2);
    assert!(
        !fs::read_to_string(root.join("removed"))
            .unwrap()
            .contains("/scratch/7100")
    );

    plan.slurm.setup.push("exit 39".into());
    let failed = run_job(root, &plan, "7101", 39);
    assert!(failed.state.services.is_empty());
    assert!(failed.logs["worker"].is_empty());
    assert_eq!(failed.events.len(), 2);

    plan.slurm.setup.clear();
    let completed = run_job(root, &plan, "7102", 0);
    let worker = &completed.state.services[0];
    assert_eq!(worker.service_name, "worker");
    assert_eq!(worker.completed_successfully, Some(true));
    assert_eq!(worker.last_exit_code, Some(0));
    assert_eq!(worker.restart_count, Some(0));
    assert_eq!(completed.events[1].kind, "service.started");
    assert_eq!(completed.events[2].kind, "service.exited");
    assert_eq!(completed.events[2].exit_code, Some(0));
    assert!(
        completed.events[2]
            .log_offset
            .is_some_and(|offset| offset > 0)
    );
    assert!(
        completed.logs["worker"]
            .iter()
            .any(|line| line.ends_with("command exited rc=0"))
    );
}

#[test]
fn cancelling_a_registered_service_records_the_signal_and_reaps_the_launcher() {
    let dir = tempfile::tempdir().unwrap();
    let mut plan = scratch_plan(dir.path(), ScratchScope::Shared, 0);
    plan.ordered_services[0].execution = ExecutionSpec::Exec(vec![
        "bash".into(),
        "-c".into(),
        // Signal only the parent recorded in this fixture's own state file,
        // once its first service has been registered. Bound both waits.
        r#"set -eu
trap 'exit 143' TERM
echo 'running before cancellation'
for ((i=0; i<200; i++)); do
  if grep -q 'service.started' "$HPC_COMPOSE_JOB_DIR/events.jsonl"; then
    grep -q "\"supervisor_pid\": $PPID," "$HPC_COMPOSE_JOB_DIR/state.json"
    kill -TERM "$PPID"
    for ((j=0; j<200; j++)); do sleep 0.05; done
    break
  fi
  sleep 0.05
done
exit 91"#
            .into(),
    ]);
    let cancelled = run_job(dir.path(), &plan, "7103", 143);
    assert_eq!(cancelled.events[2].kind, "job.signal_received");
    assert_eq!(cancelled.events[2].signal.as_deref(), Some("TERM"));
    assert_eq!(cancelled.events[3].kind, "service.exited");
    assert_eq!(cancelled.events[3].stop_reason.as_deref(), Some("cleanup"));
    assert_eq!(cancelled.state.services[0].last_exit_code, Some(143));
    assert!(
        cancelled.logs["worker"]
            .iter()
            .any(|line| line == "running before cancellation")
    );
}

#[test]
fn an_exit_before_readiness_preserves_the_workload_status() {
    let dir = tempfile::tempdir().unwrap();
    let mut plan = scratch_plan(dir.path(), ScratchScope::Shared, 36);
    plan.ordered_services[0].readiness = Some(ReadinessSpec::Log {
        pattern: "^READY$".into(),
        timeout: Some(crate::spec::SpecDuration(5)),
    });
    let failed = run_job(dir.path(), &plan, "7104", 36);
    assert_eq!(failed.state.services[0].last_exit_code, Some(36));
    assert!(
        !failed
            .events
            .iter()
            .any(|event| event.kind == "service.ready")
    );
}

#[test]
fn batch_and_sibling_steps_use_the_same_normalized_destinations() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut plan = scratch_plan(root, ScratchScope::Shared, 0);
    plan.runtime.backend = RuntimeBackend::Pyxis;
    plan.slurm.scratch.as_mut().unwrap().mount = "/temporary/../scratch//".into();
    let service = &mut plan.ordered_services[0];
    service.runtime_image = root.join("image.sqsh");
    service.source = crate::planner::ImageSource::LocalSqsh(service.runtime_image.clone());
    service.execution = ExecutionSpec::Exec(vec!["/bin/sh".into(), "-c".into(), "exit 0".into()]);
    service.volumes = vec![
        "/shared/data:/inputs/./files/:ro".into(),
        "/shared/data:/other/../inputs//files:ro".into(),
    ];
    run_job(root, &plan, "7105", 0);
    let batch = fs::read_to_string(root.join("mounts")).unwrap();
    let job_root = root.join(".hpc-compose/7105");
    let scratch_host = root.join("scratch/7105");
    let request = SiblingShellRequest {
        job_id: "7105",
        compute_node: Some("node01"),
        service: &plan.ordered_services[0],
        runtime: &plan.runtime,
        compose_dir: root,
        job_runtime_host_dir: &job_root,
        resume_host_dir: None,
        scratch_mount: Some((&scratch_host, "/scratch/.")),
        attempt: None,
        is_resume: false,
        options: &RenderOptions::default(),
        allocation_gpu_requested: false,
        command: &[],
        extra_env: &BTreeMap::new(),
    };
    let sibling = build_sibling_shell_step_args(&request).unwrap();
    let sibling_mounts = sibling
        .args
        .iter()
        .find_map(|arg| arg.strip_prefix("--container-mounts="))
        .unwrap();
    assert_eq!(sibling.env["HPC_COMPOSE_SCRATCH_DIR"], "/scratch");
    for mounts in [batch.trim(), sibling_mounts] {
        let mounts = mounts.split(',').collect::<Vec<_>>();
        assert!(mounts.contains(&format!("{}:/scratch", scratch_host.display()).as_str()));
        assert_eq!(
            mounts
                .iter()
                .filter(|item| item.ends_with(":/scratch"))
                .count(),
            1
        );
        assert_eq!(
            mounts
                .iter()
                .filter(|item| **item == "/shared/data:/inputs/files:ro")
                .count(),
            1
        );
    }

    let mut conflicting = plan.ordered_services[0].clone();
    conflicting
        .volumes
        .push("/shared/extra:/scratch//:ro".into());
    let error = build_sibling_shell_step_args(&SiblingShellRequest {
        service: &conflicting,
        ..request
    })
    .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("reserved runtime mount destination '/scratch'")
    );
    plan.ordered_services[0] = conflicting;
    assert_eq!(
        render_script(&plan).unwrap_err().to_string(),
        error.to_string()
    );
}

#[test]
fn optional_site_mounts_yield_to_configured_and_explicit_destinations() {
    // Simulate the site's optional /scratch directory without depending on
    // the machine that runs the test.
    let mut helpers = String::new();
    super::super::runtime_env::render_mount_helpers(&mut helpers);
    let helpers = helpers.replace("[[ -d /scratch ]]", "[[ -d / ]]");
    let script = format!(
        r#"set -eu
{helpers}
JOB_TMP=/job
RESUME_ENABLED=0
SCRATCH_HOST_PATH=/scratch/jobs/42
SCRATCH_CONTAINER_PATH=/scratch
HPC_COMPOSE_SERVICE_SCRATCH_ENABLED=1
build_pyxis_mounts
echo
HPC_COMPOSE_SERVICE_SCRATCH_ENABLED=0
build_pyxis_mounts /shared/readonly:/scratch:ro
echo
build_pyxis_mounts
"#
    );
    let output = Command::new(bash_executable())
        .arg("-c")
        .arg(script)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mounts = String::from_utf8(output.stdout).unwrap();
    let selected = mounts
        .lines()
        .map(|line| {
            line.split(',')
                .filter(|spec| spec.split(':').nth(1) == Some("/scratch"))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        selected,
        [
            vec!["/scratch/jobs/42:/scratch"],
            vec!["/shared/readonly:/scratch:ro"],
            vec!["/scratch:/scratch"],
        ]
    );
}

#[test]
fn stage_out_attempts_all_eligible_paths_and_retains_failed_exports() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    write_executable(
        &root.join("cp"),
        r#"#!/usr/bin/env bash
printf '%s\n' "${!#}" >> "$SLURM_SUBMIT_DIR/copies"
case "${!#}" in */fail-42) exit 42 ;; */fail-43) exit 43 ;; esac
exec /bin/cp "$@"
"#,
    );
    write_executable(
        &root.join("mkdir"),
        r#"#!/usr/bin/env bash
if [[ "${!#}" == */blocked ]]; then exit 44; fi
exec /bin/mkdir "$@"
"#,
    );
    for (scope, workload, targets, first_failure) in [
        (ScratchScope::Shared, 0, ["fail-42", "ok"], 42),
        (ScratchScope::Shared, 0, ["ok", "fail-43"], 43),
        (ScratchScope::Shared, 0, ["blocked/data", "ok"], 44),
        (ScratchScope::Shared, 37, ["fail-42", "fail-43"], 42),
        (ScratchScope::NodeLocal, 0, ["fail-42", "ok"], 42),
        (ScratchScope::NodeLocal, 0, ["ok", "fail-43"], 43),
    ] {
        for file in ["copies", "ok", "fail-42", "fail-43", "skip"] {
            let _ = fs::remove_file(root.join(file));
        }
        for subdir in ["blocked", "scratch", ".hpc-compose"] {
            let _ = fs::remove_dir_all(root.join(subdir));
        }
        let mut plan = scratch_plan(root, scope, workload);
        let skipped = if workload == 0 {
            StageOutWhen::OnFailure
        } else {
            StageOutWhen::OnSuccess
        };
        for (target, when) in [
            (targets[0], StageOutWhen::Always),
            (targets[1], StageOutWhen::Always),
            ("skip", skipped),
        ] {
            plan.slurm.stage_out.push(StageOutConfig {
                from: "/work/payload".into(),
                to: root.join(target).display().to_string(),
                when,
                mode: StageMode::Copy,
            });
        }
        let expected = if workload != 0 {
            workload
        } else {
            first_failure
        };
        let job = run_job(root, &plan, "7001", expected);
        let copies = fs::read_to_string(root.join("copies")).unwrap();
        assert!(!copies.contains("skip") && !copies.contains("blocked/data"));
        for target in targets.iter().filter(|target| target.starts_with("fail")) {
            assert!(copies.contains(target));
        }
        if targets.contains(&"ok") {
            assert_eq!(fs::read_to_string(root.join("ok")).unwrap(), "saved\n");
        }
        assert!(root.join("scratch/7001/payload").is_file());
        assert_eq!(job.state.services[0].last_exit_code, Some(workload));
        assert!(
            job.logs["worker"]
                .iter()
                .any(|line| line.ends_with(&format!("command exited rc={workload}")))
        );
        let export = job
            .events
            .iter()
            .find(|event| event.kind == "job.stage_out_failed")
            .expect("export failure event");
        assert_eq!(export.exit_code, Some(first_failure));
    }
}

#[test]
fn scratch_and_stage_paths_expand_only_the_job_id() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let literal =
        "a 'quote' \"double\" $(touch unexpected) $HOME [*]\nHPC_COMPOSE_STAGE_IN_NODE\nend";
    for (job_id, scope) in [
        ("7002", ScratchScope::Shared),
        ("7003", ScratchScope::NodeLocal),
    ] {
        let mut plan = scratch_plan(root, scope, 0);
        let scratch = plan.slurm.scratch.as_mut().unwrap();
        scratch.base = format!("{}/${{SLURM_JOB_ID}}/{literal}", root.display());
        scratch.cleanup = ScratchCleanupPolicy::Never;
        plan.slurm.stage_in.push(StageInConfig {
            from: Some(format!("{}/in-${{SLURM_JOB_ID}}", root.display())),
            to: format!("/work/{literal}-${{SLURM_JOB_ID}}\n"),
            mode: StageMode::Copy,
            hf: None,
        });
        plan.slurm.stage_out.push(StageOutConfig {
            from: format!("/work/{literal}-${{SLURM_JOB_ID}}\n"),
            to: format!(
                "{}/out-${{SLURM_JOB_ID}}/{literal}-${{SLURM_JOB_ID}}",
                root.display()
            ),
            mode: StageMode::Copy,
            when: StageOutWhen::OnSuccess,
        });
        fs::write(root.join(format!("in-{job_id}")), job_id).unwrap();
        run_job(root, &plan, job_id, 0);
        let output = root.join(format!("out-{job_id}/{literal}-{job_id}"));
        assert_eq!(fs::read_to_string(output).unwrap(), job_id);
        assert!(
            root.join(format!("{job_id}/{literal}/{job_id}/payload"))
                .exists()
        );
        assert!(!root.join("unexpected").exists());
    }
}

#[test]
fn cleanup_uses_owned_paths_after_environment_and_setup_overrides() {
    use RuntimeCacheCleanupPolicy as Cache;
    use ScratchCleanupPolicy as Scratch;
    for (cache, scratch, exit_code, cleanup) in [
        (Cache::Never, Scratch::Never, 0, false),
        (Cache::OnSuccess, Scratch::OnSuccess, 0, true),
        (Cache::OnSuccess, Scratch::OnSuccess, 31, false),
        (Cache::Always, Scratch::Always, 31, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        write_executable(
            &root.join("rm"),
            r#"#!/usr/bin/env bash
for target in "$@"; do
  case "$target" in -*) continue ;; esac
  printf '%s %s\n' "$SLURMD_NODENAME" "$target" >> "$SLURM_SUBMIT_DIR/removals"
done
"#,
        );
        let mut plan = scratch_plan(root, ScratchScope::NodeLocal, exit_code);
        plan.slurm.scratch.as_mut().unwrap().cleanup = scratch;
        plan.slurm.cleanup.runtime_cache = cache;
        let shared = root.join("persistent");
        fs::create_dir(&shared).unwrap();
        plan.slurm
            .software_env
            .env
            .insert("ENROOT_CACHE_PATH".into(), shared.display().to_string());
        plan.slurm.setup.push("export SCRATCH_HOST_PATH=$ENROOT_CACHE_PATH ENROOT_DATA_PATH=$ENROOT_CACHE_PATH ENROOT_TEMP_PATH=$ENROOT_CACHE_PATH".into());
        run_job(root, &plan, "7004", exit_code);
        let removed = fs::read_to_string(root.join("removals")).unwrap();
        assert!(!removed.contains("persistent"), "{removed}");
        for directory in ["cache", "data", "tmp"] {
            assert_eq!(
                removed.contains(&format!("/cache/runtime/7004/{directory}\n")),
                cleanup
            );
        }
        for node in ["node01", "node02"] {
            assert_eq!(
                removed
                    .matches(&format!("{node} {}/scratch/7004\n", root.display()))
                    .count(),
                usize::from(cleanup)
            );
        }
    }
}

#[test]
fn distributed_host_services_can_open_the_wrapper_and_advertised_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/flux-nested.yaml");
    let vars = BTreeMap::from([("CACHE_DIR".into(), root.join("cache").display().to_string())]);
    let spec = ComposeSpec::load_with_interpolation_vars(&example, &vars).unwrap();
    let plan = crate::planner::build_plan(&example, spec).unwrap();
    let mut runtime = crate::runtime_plan::build_runtime_plan(&plan);
    write_executable(
        &root.join("flux"),
        r#"#!/usr/bin/env bash
set -eu
[[ "$1" == start && "$HPC_COMPOSE_DIST_NNODES" == 2 ]]
for path in "$HPC_COMPOSE_NODELIST_FILE" "$HPC_COMPOSE_SERVICE_NODELIST_FILE" "$HPC_COMPOSE_DIST_HOSTFILE"; do
  grep -q '^node02' "$path"
done
if [[ -n "${HPC_COMPOSE_MPI_TYPE:-}" ]]; then grep -q '^node02' "$HPC_COMPOSE_MPI_HOSTFILE"; fi
[[ -r "$HPC_COMPOSE_SERVICE_LOG" ]]
printf '%s\n' "$HPC_COMPOSE_DIST_NODE_RANK" >> "$HPC_COMPOSE_PHASE_FILE"
"#,
    );
    for (job_id, mpi) in [("7005", false), ("7006", true)] {
        if mpi {
            runtime.ordered_services[0].slurm.mpi = Some(MpiConfig {
                mpi_type: MpiType::new("pmix").unwrap(),
                profile: None,
                implementation: None,
                expected_ranks: None,
                host_mpi: None,
            });
        }
        run_job(root, &runtime, job_id, 0);
        let job = root.join(".hpc-compose").join(job_id);
        assert_eq!(
            fs::read_to_string(job.join("phases/flux.jsonl")).unwrap(),
            "0\n1\n"
        );
    }
}

#[test]
fn log_readiness_requires_evidence_from_the_current_launch() {
    for (second_launch, expected_ready_events) in [
        ("echo waiting", 1),
        ("echo READY", 2),
        ("echo READY > \"$HPC_COMPOSE_SERVICE_LOG\"", 2),
        (
            "{ echo READY; for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20; do echo \"padding-line-$i-0123456789abcdef0123456789abcdef\"; done; } > \"$HPC_COMPOSE_SERVICE_LOG\"",
            2,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let mut plan = scratch_plan(root, ScratchScope::Shared, 0);
        let service = &mut plan.ordered_services[0];
        service.readiness = Some(ReadinessSpec::Log {
            pattern: "^READY$".into(),
            timeout: Some(crate::spec::SpecDuration(5)),
        });
        service.failure_policy = ServiceFailurePolicy {
            mode: ServiceFailureMode::RestartOnFailure,
            max_restarts: 1,
            backoff_seconds: 0,
            window_seconds: 60,
            max_restarts_in_window: 1,
        };
        service.execution = ExecutionSpec::Exec(vec![
            "/bin/sh".into(),
            "-c".into(),
            format!(
                "if [ ! -f launched ]; then touch launched; echo READY; exit 42; fi\n{second_launch}"
            ),
        ]);
        let job = run_job(root, &plan, "7007", 0);
        let worker = &job.state.services[0];
        assert_eq!(worker.restart_count, Some(1));
        assert_eq!(worker.failure_restart_count, Some(1));
        assert_eq!(worker.last_exit_code, Some(0));
        assert_eq!(worker.completed_successfully, Some(true));
        assert_eq!(
            job.events
                .iter()
                .filter(|event| event.kind == "service.exited")
                .map(|event| event.exit_code)
                .collect::<Vec<_>>(),
            [Some(42), Some(0)]
        );
        assert!(
            job.events
                .iter()
                .any(|event| event.kind == "service.restarted")
        );
        assert!(
            job.logs["worker"]
                .iter()
                .any(|line| line.ends_with("command exited rc=0"))
        );
        let ready_count = job
            .events
            .iter()
            .filter(|event| event.kind == "service.ready")
            .count();
        assert_eq!(
            ready_count, expected_ready_events,
            "{second_launch}\n{:?}",
            job.events
        );
    }
}

#[test]
fn model_stage_in_downloads_once_and_populates_each_nodes_scratch() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut plan = scratch_plan(root, ScratchScope::NodeLocal, 0);
    plan.slurm.scratch.as_mut().unwrap().mount = "/scratch/../work//".into();
    plan.slurm.stage_in.push(StageInConfig {
        from: None,
        to: "/temporary/../work//./model-${SLURM_JOB_ID}".into(),
        mode: StageMode::Copy,
        hf: Some(crate::spec::HfStageSource {
            repo: "org/model".into(),
            revision: "abc1234def".into(),
            kind: crate::spec::HfStageKind::Model,
        }),
    });
    write_executable(
        &root.join("huggingface-cli"),
        r#"#!/usr/bin/env bash
set -eu
[[ "$1" == download && "$2" == org/model && "$5" == --local-dir ]]
echo download >> "$SLURM_SUBMIT_DIR/downloads"
echo weights > "$6/data"
"#,
    );
    // Both nodes see the same scratch pathname but write to separate disks.
    write_executable(
        &root.join("cp"),
        r#"#!/usr/bin/env bash
set -eu
[[ "${!#}" == "$SLURM_SUBMIT_DIR/scratch/7008/model-7008" ]]
exec /bin/cp "${@:1:$#-1}" "$SLURM_SUBMIT_DIR/$SLURMD_NODENAME"
"#,
    );
    run_job(root, &plan, "7008", 0);
    assert_eq!(
        fs::read_to_string(root.join("downloads")).unwrap(),
        "download\n"
    );
    for node in ["node01", "node02"] {
        assert_eq!(
            fs::read_to_string(root.join(node).join("data")).unwrap(),
            "weights\n"
        );
    }
}

#[test]
fn forwarding_usr1_with_exited_sibling_preserves_wait_pid_and_delivers_signal() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut plan = scratch_plan(root, ScratchScope::Shared, 0);
    plan.slurm.signal = Some(SignalConfig {
        name: SignalName::Usr1,
        at: crate::spec::SpecDuration(60),
        shell: SignalShellTarget::Batch,
    });

    let mut long_svc = plan.ordered_services[0].clone();
    long_svc.name = "long".into();
    long_svc.execution = ExecutionSpec::Exec(vec![
        "bash".into(),
        "-c".into(),
        r#"set -eu
trap 'echo delivered > "$SLURM_SUBMIT_DIR/usr1-delivered"; exit 0' USR1
for ((i=0; i<200; i++)); do
  if grep -q '"kind":"service.exited","service":"short"' "$HPC_COMPOSE_JOB_DIR/events.jsonl"; then
    grep -q "\"supervisor_pid\": $PPID," "$HPC_COMPOSE_JOB_DIR/state.json"
    kill -USR1 "$PPID"
    for ((j=0; j<200; j++)); do sleep 0.05; done
    break
  fi
  sleep 0.05
done
exit 91"#
            .into(),
    ]);

    let mut short_svc = plan.ordered_services[0].clone();
    short_svc.name = "short".into();
    short_svc.execution = ExecutionSpec::Exec(vec!["/bin/sh".into(), "-c".into(), "exit 0".into()]);

    let mut after_svc = plan.ordered_services[0].clone();
    after_svc.name = "after".into();
    after_svc.depends_on = vec![
        ServiceDependency {
            name: "short".into(),
            condition: DependencyCondition::ServiceCompletedSuccessfully,
            implicit: false,
        },
        ServiceDependency {
            name: "long".into(),
            condition: DependencyCondition::ServiceCompletedSuccessfully,
            implicit: false,
        },
    ];
    after_svc.execution = ExecutionSpec::Exec(vec![
        "/bin/sh".into(),
        "-c".into(),
        "echo ok > \"$SLURM_SUBMIT_DIR/after-ran\"; exit 0".into(),
    ]);

    plan.ordered_services = vec![long_svc, short_svc, after_svc];
    let job = run_job(root, &plan, "7109", 0);
    assert_eq!(
        fs::read_to_string(root.join("usr1-delivered")).unwrap(),
        "delivered\n"
    );
    assert_eq!(fs::read_to_string(root.join("after-ran")).unwrap(), "ok\n");
    assert!(
        job.events
            .iter()
            .any(|event| event.kind == "job.signal_forwarded"
                && event.signal.as_deref() == Some("USR1")),
        "expected job.signal_forwarded for USR1 in {:?}",
        job.events
    );
    for svc_name in ["long", "short", "after"] {
        let svc = job
            .state
            .services
            .iter()
            .find(|s| s.service_name == svc_name)
            .expect("service in state");
        assert_eq!(svc.completed_successfully, Some(true), "{svc_name}");
        assert_eq!(svc.last_exit_code, Some(0), "{svc_name}");
    }
}

#[test]
fn bootstrap_failure_skips_stage_out_and_does_not_emit_stage_out_failed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let mut plan = scratch_plan(root, ScratchScope::NodeLocal, 0);
    plan.slurm.stage_out.push(StageOutConfig {
        from: "/work/payload".into(),
        to: root.join("exported").display().to_string(),
        when: StageOutWhen::Always,
        mode: StageMode::Copy,
    });
    write_executable(
        &root.join("mkdir"),
        r#"#!/usr/bin/env bash
if [[ "${!#}" == */scratch/7110 ]]; then exit 31; fi
exec /bin/mkdir "$@"
"#,
    );
    write_executable(
        &root.join("cp"),
        "#!/bin/sh\necho attempted >> \"$SLURM_SUBMIT_DIR/stage-out-attempted\"\nexit 42\n",
    );

    let job = run_job(root, &plan, "7110", 31);
    assert!(job.state.services.is_empty());
    assert_eq!(job.events.len(), 2, "events: {:?}", job.events);
    assert!(
        !job.events
            .iter()
            .any(|event| event.kind == "job.stage_out_failed"),
        "bootstrap failure must not emit job.stage_out_failed"
    );
    assert!(!root.join("stage-out-attempted").exists());
    assert!(!root.join(".hpc-compose/7110/stage-out-node.sh").exists());
}

#[test]
fn unsafe_or_empty_slurm_job_id_is_refused_before_touching_scratch() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let plan = scratch_plan(root, ScratchScope::Shared, 0);
    let script_path = root.join("run.sbatch");
    fs::write(&script_path, render_script(&plan).unwrap()).unwrap();

    fs::create_dir_all(root.join("scratch")).unwrap();
    fs::create_dir_all(root.join("cache/runtime")).unwrap();
    let root_canary = root.join("canary");
    let scratch_canary = root.join("scratch/canary");
    let cache_canary = root.join("cache/runtime/canary");
    fs::write(&root_canary, "keep-root").unwrap();
    fs::write(&scratch_canary, "keep-scratch").unwrap();
    fs::write(&cache_canary, "keep-cache").unwrap();

    let path = std::env::var("PATH").unwrap();
    for (job_id, expected_err) in [
        (None, "SLURM_JOB_ID must be non-empty"),
        (Some(""), "SLURM_JOB_ID must be non-empty"),
        (Some("."), "Refusing unsafe SLURM_JOB_ID"),
        (Some(".."), "Refusing unsafe SLURM_JOB_ID"),
        (Some("a/b"), "Refusing unsafe SLURM_JOB_ID"),
        (Some("/etc"), "Refusing unsafe SLURM_JOB_ID"),
    ] {
        let mut cmd = Command::new(bash_executable());
        cmd.arg(&script_path)
            .current_dir(root)
            .env_clear()
            .env("HOME", root)
            .env("USER", "test")
            .env("PATH", &path)
            .env("SLURM_SUBMIT_DIR", root);
        if let Some(id) = job_id {
            cmd.env("SLURM_JOB_ID", id);
        }
        let output = cmd.output().expect("run script with unsafe SLURM_JOB_ID");
        assert!(
            !output.status.success(),
            "expected failure for SLURM_JOB_ID={job_id:?}"
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains(expected_err),
            "SLURM_JOB_ID={job_id:?}: expected '{expected_err}' in stderr:\n{stderr}"
        );
        assert!(!root.join(".hpc-compose").exists());
        assert_eq!(fs::read_to_string(&root_canary).unwrap(), "keep-root");
        assert_eq!(fs::read_to_string(&scratch_canary).unwrap(), "keep-scratch");
        assert_eq!(fs::read_to_string(&cache_canary).unwrap(), "keep-cache");
    }
}
