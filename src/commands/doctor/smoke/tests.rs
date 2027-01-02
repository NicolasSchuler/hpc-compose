use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::cluster::MpiInstallationProfile;
use hpc_compose::context::{ResolvedBinaries, ResolvedContext, ResolvedValue, ValueSource};
use hpc_compose::planner::{ExecutionSpec, ImageSource, ServicePlacement};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService};
use hpc_compose::spec::{
    MpiConfig, MpiProfile, MpiType, RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig,
    SlurmConfig,
};

use super::sbatch_wait::{
    SmokeScriptFile, cancel_timed_out_probe, parse_submitted_job_id, read_smoke_service_log,
    run_sbatch_wait, run_sbatch_wait_until, run_sbatch_wait_until_with_drain, spawn_sbatch_wait,
};
use super::scripts::{
    FabricCheck, FabricCheckSelection, build_mpi_smoke_plan, fabric_smoke_shell,
    gpu_resources_requested, mpi_expected_ranks, mpi_profile_warnings, parse_smoke_check_records,
    parse_smoke_check_status, redacted_host_mpi_env, select_mpi_service,
};
use super::{
    FabricSmokeOptions, MpiSmokeOptions, SmokeProbeOutcome, doctor_fabric_smoke, doctor_mpi_smoke,
    format_smoke_text,
};
use crate::interrupt::InterruptedError;
use crate::mpi_util::advertised_mpi_types;
use crate::output::doctor::{MpiSmokeSubmitResult, SmokeCheckRecord, SmokeCheckStatus};
use crate::progress::WaitProgress;
use crate::tracked_paths::log_file_name_for_service;

fn resolved_string(value: &str) -> ResolvedValue<String> {
    ResolvedValue {
        value: value.to_string(),
        source: ValueSource::Cli,
    }
}

fn resolved_path(value: &Path) -> ResolvedValue<PathBuf> {
    ResolvedValue {
        value: value.to_path_buf(),
        source: ValueSource::Cli,
    }
}

fn binaries_with_srun(srun: &Path) -> ResolvedBinaries {
    ResolvedBinaries {
        enroot: resolved_string("/definitely/missing-enroot"),
        apptainer: resolved_string("/definitely/missing-apptainer"),
        singularity: resolved_string("/definitely/missing-singularity"),
        salloc: resolved_string("/definitely/missing-salloc"),
        sbatch: resolved_string("/definitely/missing-sbatch"),
        srun: resolved_string(&srun.display().to_string()),
        scontrol: resolved_string("/definitely/missing-scontrol"),
        sinfo: resolved_string("/definitely/missing-sinfo"),
        squeue: resolved_string("/definitely/missing-squeue"),
        sacct: resolved_string("/definitely/missing-sacct"),
        sstat: resolved_string("/definitely/missing-sstat"),
        scancel: resolved_string("/definitely/missing-scancel"),
        ssh: resolved_string("/definitely/missing-ssh"),
        rsync: resolved_string("/definitely/missing-rsync"),
        ssh_keygen: resolved_string("/definitely/missing-ssh-keygen"),
        cosign: resolved_string("/definitely/missing-cosign"),
    }
}

fn write_executable(path: &Path, body: &str) {
    crate::platform::write_test_script(path, body);
}

fn mpi_config(expected_ranks: Option<u32>) -> MpiConfig {
    MpiConfig {
        mpi_type: MpiType::new("pmix").expect("mpi type"),
        profile: None,
        implementation: None,
        expected_ranks,
        host_mpi: None,
    }
}

fn runtime_service(name: &str, mpi: Option<MpiConfig>) -> RuntimeService {
    RuntimeService {
        name: name.into(),
        wrap: None,
        runtime_image: PathBuf::from(format!("/cache/{name}.sqsh")),
        execution: ExecutionSpec::Shell("echo ready".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig {
            mpi,
            ..ServiceSlurmConfig::default()
        },
        prepare: None,
        read_only: false,
        source: ImageSource::Remote("docker://example.com/app:1".into()),
    }
}

fn runtime_plan(services: Vec<RuntimeService>) -> RuntimePlan {
    RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: services,
    }
}

#[test]
fn mpi_service_selection_reports_actionable_errors() {
    let no_mpi = runtime_plan(vec![runtime_service("plain", None)]);
    assert!(
        select_mpi_service(&no_mpi, None)
            .expect_err("no mpi")
            .to_string()
            .contains("requires at least one service")
    );
    assert!(
        select_mpi_service(&no_mpi, Some("missing"))
            .expect_err("missing")
            .to_string()
            .contains("service 'missing' not found in the compose plan (available: plain)")
    );
    assert!(
        select_mpi_service(&no_mpi, Some("plain"))
            .expect_err("non mpi")
            .to_string()
            .contains("does not define slurm.mpi")
    );

    let multiple = runtime_plan(vec![
        runtime_service("a", Some(mpi_config(None))),
        runtime_service("b", Some(mpi_config(None))),
    ]);
    let err = select_mpi_service(&multiple, None).expect_err("multiple mpi services");
    assert!(err.to_string().contains("a, b"));
    assert_eq!(
        select_mpi_service(&multiple, Some("b"))
            .expect("requested service")
            .name,
        "b"
    );
}

#[test]
fn mpi_expected_ranks_prefers_explicit_then_placement() {
    let explicit = runtime_service("explicit", Some(mpi_config(Some(8))));
    assert_eq!(mpi_expected_ranks(&explicit), 8);

    let mut service = runtime_service("ntasks", Some(mpi_config(None)));
    service.placement.ntasks = Some(4);
    assert_eq!(mpi_expected_ranks(&service), 4);

    service.placement.ntasks = None;
    service.placement.ntasks_per_node = Some(3);
    service.placement.nodes = 2;
    assert_eq!(mpi_expected_ranks(&service), 6);

    service.placement.ntasks_per_node = None;
    assert_eq!(mpi_expected_ranks(&service), 1);
}

#[test]
fn sbatch_wait_reports_success_failure_and_timeout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script = tmpdir.path().join("job.sbatch");
    fs::write(&script, "#!/bin/sh\n").expect("script");

    let success = tmpdir.path().join("sbatch-success");
    write_executable(
        &success,
        "#!/bin/sh\nprintf 'Submitted batch job 12345\\n'\n",
    );
    let result = run_sbatch_wait(
        success.to_str().expect("success path"),
        "/definitely/missing-scancel",
        &script,
        Duration::from_secs(5),
        &WaitProgress::new(false, "probe", None),
    )
    .expect("success sbatch");
    assert!(result.success);
    assert_eq!(result.status, Some(0));
    assert_eq!(parse_submitted_job_id(&result.stdout, true), Some("12345"));

    let failure = tmpdir.path().join("sbatch-failure");
    write_executable(&failure, "#!/bin/sh\nprintf 'boom\\n' >&2\nexit 9\n");
    let result = run_sbatch_wait(
        failure.to_str().expect("failure path"),
        "/definitely/missing-scancel",
        &script,
        Duration::from_secs(5),
        &WaitProgress::new(false, "probe", None),
    )
    .expect("failed sbatch");
    assert!(!result.success);
    assert_eq!(result.status, Some(9));
    assert!(result.stderr.contains("boom"));

    let slow = tmpdir.path().join("sbatch-slow");
    write_executable(&slow, "#!/bin/sh\nexec sleep 2\n");
    let result = run_sbatch_wait(
        slow.to_str().expect("slow path"),
        "/definitely/missing-scancel",
        &script,
        Duration::from_millis(100),
        &WaitProgress::new(false, "probe", None),
    )
    .expect("timeout sbatch");
    assert!(!result.success);
    assert!(result.timed_out);
}

#[test]
fn submitted_job_id_parsing_accepts_only_complete_acknowledgement_lines() {
    // Legacy sbatch acknowledgement, with or without a cluster suffix.
    assert_eq!(
        parse_submitted_job_id("Submitted batch job 987\n", false),
        Some("987")
    );
    assert_eq!(
        parse_submitted_job_id("Submitted batch job 55 on cluster alpha\n", false),
        Some("55")
    );
    // `--parsable` output: the id, optionally with `;cluster`.
    assert_eq!(parse_submitted_job_id("4711\n", false), Some("4711"));
    assert_eq!(parse_submitted_job_id("4711;alpha\n", false), Some("4711"));
    // A partial line may still grow (`12` -> `12345`): only trusted at EOF.
    assert_eq!(
        parse_submitted_job_id("Submitted batch job 12", false),
        None
    );
    assert_eq!(
        parse_submitted_job_id("Submitted batch job 12", true),
        Some("12")
    );
    // Numbers in unrelated output are never job ids.
    assert_eq!(parse_submitted_job_id("queued 654 status ok\n", true), None);
    assert_eq!(
        parse_submitted_job_id("sbatch: error: QOSMaxSubmitJobPerUserLimit 64\n", true),
        None
    );
    assert_eq!(
        parse_submitted_job_id("Submitted batch job abc\n", true),
        None
    );
    assert_eq!(
        parse_submitted_job_id("warning: partition busy\nSubmitted batch job 31\n", false),
        Some("31")
    );
}

#[test]
fn sbatch_wait_interrupt_drains_output_then_cancels_the_acknowledged_job() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script = tmpdir.path().join("job.sbatch");
    fs::write(&script, "#!/bin/sh\n").expect("script");
    let marker = tmpdir.path().join("acknowledged");
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = tmpdir.path().join("scancel");
    write_executable(
        &scancel,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n",
            scancel_log.display()
        ),
    );
    // One sbatch keeps waiting; the other already exited from the same
    // Ctrl-C (the shared process group) before the loop saw the flag.
    for (name, tail) in [("waiting", "exec sleep 30"), ("exited", "exit 130")] {
        let _ = fs::remove_file(&marker);
        let _ = fs::remove_file(&scancel_log);
        let sbatch = tmpdir.path().join(format!("sbatch-{name}"));
        write_executable(
            &sbatch,
            &format!(
                "#!/bin/sh\nprintf 'Submitted batch job 4343\\n'\n: > '{}'\n{tail}\n",
                marker.display()
            ),
        );
        let started = Instant::now();
        let err = run_sbatch_wait_until_with_drain(
            sbatch.to_str().expect("sbatch path"),
            scancel.to_str().expect("scancel path"),
            &script,
            Duration::from_secs(20),
            Duration::from_millis(150),
            &WaitProgress::new(false, "probe", None),
            || marker.exists(),
        )
        .expect_err("Ctrl-C must surface as an interrupted error");
        assert!(started.elapsed() < Duration::from_secs(10), "{name}");
        let interrupted = err
            .downcast_ref::<InterruptedError>()
            .unwrap_or_else(|| panic!("{name}: expected InterruptedError, got {err:#}"));
        assert!(
            interrupted.detail.contains("cancelled probe job 4343"),
            "{name}: {}",
            interrupted.detail
        );
        assert_eq!(
            fs::read_to_string(&scancel_log)
                .expect("scancel log")
                .trim(),
            "4343",
            "{name}"
        );
    }
}

#[test]
fn sbatch_wait_interrupt_without_job_id_skips_scancel_and_points_at_squeue() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script = tmpdir.path().join("job.sbatch");
    fs::write(&script, "#!/bin/sh\n").expect("script");
    let sbatch = tmpdir.path().join("sbatch-silent");
    // The id line is still partial (no newline) when Ctrl-C arrives.
    write_executable(
        &sbatch,
        "#!/bin/sh\nprintf 'Submitted batch job 9'\nexec sleep 30\n",
    );
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = tmpdir.path().join("scancel");
    write_executable(
        &scancel,
        &format!("#!/bin/sh\n: > '{}'\n", scancel_log.display()),
    );
    let err = run_sbatch_wait_until_with_drain(
        sbatch.to_str().expect("sbatch path"),
        scancel.to_str().expect("scancel path"),
        &script,
        Duration::from_secs(20),
        Duration::from_millis(150),
        &WaitProgress::new(false, "probe", None),
        || true,
    )
    .expect_err("interrupted");
    let interrupted = err.downcast_ref::<InterruptedError>().expect("interrupted");
    assert!(
        interrupted.detail.contains("squeue --me"),
        "{}",
        interrupted.detail
    );
    assert!(!scancel_log.exists(), "no job id means no scancel guess");
}

struct KillPidFileGuard(PathBuf);

impl Drop for KillPidFileGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Ok(raw) = fs::read_to_string(&self.0)
            && let Ok(pid) = raw.trim().parse::<libc::pid_t>()
            && pid > 0
        {
            // SAFETY: sending SIGKILL to a test-owned grandchild PID.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
        }
    }
}

#[test]
fn sbatch_wait_timeout_bounds_the_pipe_drain_when_a_grandchild_holds_stdout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script = tmpdir.path().join("job.sbatch");
    fs::write(&script, "#!/bin/sh\n").expect("script");
    let pid_file = tmpdir.path().join("grandchild.pid");
    let ready_file = tmpdir.path().join("ready");
    let _kill_guard = KillPidFileGuard(pid_file.clone());
    let sbatch = tmpdir.path().join("sbatch-grandchild");
    // The background sleep inherits stdout and keeps the pipe open after
    // sbatch itself is killed; the PID is recorded and killed on Drop.
    write_executable(
        &sbatch,
        &format!(
            "#!/bin/sh\nprintf 'Submitted batch job 77\\n'\nsleep 30 &\nprintf '%s\\n' \"$!\" > '{}'\n: > '{}'\nexec sleep 30\n",
            pid_file.display(),
            ready_file.display(),
        ),
    );
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = tmpdir.path().join("scancel");
    write_executable(
        &scancel,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\n",
            scancel_log.display()
        ),
    );
    let started = Instant::now();
    let ready_waited = std::cell::Cell::new(false);
    let result = run_sbatch_wait_until_with_drain(
        sbatch.to_str().expect("sbatch path"),
        scancel.to_str().expect("scancel path"),
        &script,
        Duration::from_millis(100),
        Duration::from_millis(100),
        &WaitProgress::new(false, "probe", None),
        || {
            // Wait for the child to publish its job id and spawn the grandchild
            // before allowing the timeout check to fire so heavy load cannot race startup.
            if !ready_waited.get() {
                let deadline = Instant::now() + Duration::from_secs(10);
                while !ready_file.exists() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(5));
                }
                ready_waited.set(true);
            }
            false
        },
    )
    .expect("timed out sbatch");
    assert!(
        ready_file.exists(),
        "fake sbatch should have printed job id and spawned grandchild before timeout"
    );
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the drain must not wait for the 30s grandchild: {:?}",
        started.elapsed()
    );
    assert!(result.timed_out);
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "77"
    );
}

#[test]
fn sbatch_wait_normal_exit_bounds_the_pipe_drain_when_a_grandchild_holds_stdout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script = tmpdir.path().join("job.sbatch");
    fs::write(&script, "#!/bin/sh\n").expect("script");
    let pid_file = tmpdir.path().join("grandchild.pid");
    let _kill_guard = KillPidFileGuard(pid_file.clone());
    let sbatch = tmpdir.path().join("sbatch-normal-grandchild");
    write_executable(
        &sbatch,
        &format!(
            "#!/bin/sh\nprintf 'Submitted batch job 88\\n'\nsleep 30 &\nprintf '%s\\n' \"$!\" > '{}'\nexit 0\n",
            pid_file.display(),
        ),
    );
    let scancel = tmpdir.path().join("scancel");
    write_executable(&scancel, "#!/bin/sh\nexit 0\n");
    let started = Instant::now();
    let result = run_sbatch_wait_until_with_drain(
        sbatch.to_str().expect("sbatch path"),
        scancel.to_str().expect("scancel path"),
        &script,
        Duration::from_secs(10),
        Duration::from_millis(200),
        &WaitProgress::new(false, "probe", None),
        || false,
    )
    .expect("normal exit sbatch");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "normal exit pipe drain must not hang on 30s grandchild: {:?}",
        started.elapsed()
    );
    assert!(result.success);
    assert!(!result.timed_out);
    assert!(result.stdout.contains("Submitted batch job 88"));
}

#[test]
fn sbatch_wait_timeout_cancels_the_submitted_probe_job() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script = tmpdir.path().join("job.sbatch");
    fs::write(&script, "#!/bin/sh\n").expect("script");
    let ready_file = tmpdir.path().join("ready");
    // `sbatch --wait` prints the job id at submission, publishes readiness,
    // then blocks until killed on timeout.
    let sbatch = tmpdir.path().join("sbatch-wait");
    write_executable(
        &sbatch,
        &format!(
            "#!/bin/sh\nprintf 'Submitted batch job 4242\\n'\n: > {}\nexec sleep 30\n",
            crate::shell_quote::quote(&ready_file.display().to_string()),
        ),
    );
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = tmpdir.path().join("scancel");
    write_executable(
        &scancel,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> {}\n",
            crate::shell_quote::quote(&scancel_log.display().to_string()),
        ),
    );

    let started = Instant::now();
    let ready_waited = std::cell::Cell::new(false);
    let result = run_sbatch_wait_until(
        sbatch.to_str().expect("sbatch path"),
        scancel.to_str().expect("scancel path"),
        &script,
        Duration::from_millis(200),
        &WaitProgress::new(false, "probe", None),
        || {
            // Wait for the child to publish its job id before allowing the
            // timeout check to fire so heavy load cannot race `/bin/sh` startup.
            if !ready_waited.get() {
                let deadline = Instant::now() + Duration::from_secs(10);
                while !ready_file.exists() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(5));
                }
                ready_waited.set(true);
            }
            false
        },
    )
    .expect("timed out sbatch");
    assert!(
        ready_file.exists(),
        "fake sbatch must publish readiness before timeout fires"
    );
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "timeout must kill the waiting sbatch"
    );
    assert!(result.timed_out);
    assert!(!result.success);
    assert_eq!(parse_submitted_job_id(&result.stdout, true), Some("4242"));
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "4242",
        "the submitted probe job must be cancelled on timeout"
    );
    assert!(
        result.stderr.contains("cancelled probe job 4242"),
        "stderr: {}",
        result.stderr
    );
}

#[test]
fn host_mpi_env_values_are_redacted_for_display() {
    let mut secrets = BTreeSet::new();
    secrets.insert("value-from-secret".to_string());
    let redacted = redacted_host_mpi_env(
        vec![
            ("TOKEN".to_string(), "supersecret".to_string()),
            ("MPI_HOME".to_string(), "/opt/mpi".to_string()),
            ("BENIGN".to_string(), "value-from-secret".to_string()),
        ],
        &secrets,
    );
    assert_eq!(
        redacted,
        vec![
            ("TOKEN".to_string(), "<redacted>".to_string()),
            ("MPI_HOME".to_string(), "/opt/mpi".to_string()),
            ("BENIGN".to_string(), "<redacted>".to_string()),
        ]
    );
}

#[test]
fn smoke_result_parsing_text_and_logs_cover_edge_cases() {
    assert_eq!(
        parse_submitted_job_id("Submitted batch job 987\n", false),
        Some("987")
    );
    assert_eq!(parse_submitted_job_id("no numeric id", true), None);
    assert_eq!(
        advertised_mpi_types("MPI plugin types are: none, pmi2, pmix, pmix_v4"),
        vec!["none", "pmi2", "pmix", "pmix_v4"]
    );

    let rendered = MpiSmokeSubmitResult {
        success: false,
        status: Some(18),
        stdout: "out".into(),
        stderr: "err\n".into(),
        service_log: Some("rank log".into()),
        checks: vec![SmokeCheckRecord {
            name: "mpi".into(),
            status: SmokeCheckStatus::Passed,
            reason: "rank ok".into(),
            stdout: String::new(),
            stderr: String::new(),
        }],
        timed_out: true,
    }
    .render_text();
    assert!(rendered.contains("submit: failed"));
    assert!(rendered.contains("timeout: yes"));
    assert!(rendered.contains("stdout:\nout\n"));
    assert!(rendered.contains("service log:\nrank log\n"));
    assert!(rendered.contains("mpi: passed (rank ok)"));

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log_path = tmpdir
        .path()
        .join(".hpc-compose/222/logs")
        .join(log_file_name_for_service("mpi-app"));
    fs::create_dir_all(log_path.parent().expect("log parent")).expect("log dir");
    fs::write(&log_path, "service output").expect("log");
    assert_eq!(
        read_smoke_service_log(tmpdir.path(), "Submitted batch job 222", "mpi-app")
            .expect("read log")
            .as_deref(),
        Some("service output")
    );
    assert!(
        read_smoke_service_log(tmpdir.path(), "no job id", "mpi-app")
            .expect("no id")
            .is_none()
    );
}

#[test]
fn fabric_smoke_text_output_includes_discovered_mpi_installations() {
    let outcome = SmokeProbeOutcome {
        service_name: "trainer".to_string(),
        requested_mpi_type: "pmix".to_string(),
        selected_mpi_profile: Some("openmpi".to_string()),
        selected_implementation: Some("openmpi".to_string()),
        advertised_mpi_types: vec!["pmix".to_string()],
        discovered_mpi_installations: vec![MpiInstallationProfile {
            name: "openmpi-5".to_string(),
            implementation: hpc_compose::spec::MpiImplementation::Openmpi,
            version: Some("5.0.3".to_string()),
            ..Default::default()
        }],
        profile_warnings: Vec::new(),
        expected_ranks: 4,
        host_mpi_bind_paths: Vec::new(),
        host_mpi_env: Vec::new(),
        rendered_srun: "srun --mpi=pmix".to_string(),
        script: "#!/bin/bash\n".to_string(),
        wrote_script: None,
        submit_result: None,
    };
    let text = format_smoke_text(&outcome, "Fabric smoke service", Some("mpi, ucx"), false);
    assert!(text.contains("Fabric smoke service: trainer"), "{text}");
    assert!(text.contains("checks: mpi, ucx"), "{text}");
    assert!(
        text.contains("discovered MPI installations: 1\n  install: openmpi-5 implementation=openmpi version=5.0.3\n"),
        "{text}"
    );
}

#[test]
fn fabric_check_selection_parses_deduplicates_and_rejects_unknowns() {
    assert_eq!(
        FabricCheckSelection::parse(None).expect("default"),
        FabricCheckSelection::Auto
    );
    assert_eq!(
        FabricCheckSelection::parse(Some("auto")).expect("auto"),
        FabricCheckSelection::Auto
    );
    let explicit = FabricCheckSelection::parse(Some("nccl,mpi,nccl")).expect("explicit");
    assert_eq!(
        explicit,
        FabricCheckSelection::Explicit([FabricCheck::Mpi, FabricCheck::Nccl].into_iter().collect())
    );
    assert!(
        FabricCheckSelection::parse(Some("mpi,auto"))
            .expect_err("mixed auto")
            .to_string()
            .contains("cannot be combined")
    );
    assert!(
        FabricCheckSelection::parse(Some("bogus"))
            .expect_err("unknown")
            .to_string()
            .contains("unknown fabric smoke check")
    );
}

#[test]
fn fabric_smoke_shell_marks_explicit_and_auto_tool_handling() {
    let mut service = runtime_service("gpu", Some(mpi_config(Some(2))));
    service.slurm.gpus_per_node = Some(2);
    let plan = runtime_plan(vec![service.clone()]);
    let auto = FabricCheckSelection::Auto.resolve(&service, &plan);
    assert_eq!(auto.label(), "mpi, nccl, ucx, ofi");
    let shell = fabric_smoke_shell(2, &auto);
    assert!(shell.contains("run_nccl_smoke_check 0"));
    assert!(shell.contains("record_smoke_check nccl skipped"));

    let explicit = FabricCheckSelection::parse(Some("nccl,ucx,ofi")).expect("explicit checks");
    let resolved = explicit.resolve(&service, &plan);
    let shell = fabric_smoke_shell(2, &resolved);
    assert!(shell.contains("run_nccl_smoke_check 1"));
    assert!(shell.contains("run_ucx_smoke_check 1"));
    assert!(shell.contains("run_ofi_smoke_check 1"));
    assert!(shell.contains("record_smoke_check nccl failed"));
}

#[test]
fn smoke_check_records_parse_from_service_log() {
    let records = parse_smoke_check_records(
        "x\nHPC_COMPOSE_SMOKE_CHECK\tmpi\tpassed\trank ok\nHPC_COMPOSE_SMOKE_CHECK\tnccl\tskipped\tall_reduce_perf not found\n",
    );
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].name, "mpi");
    assert_eq!(records[0].status, SmokeCheckStatus::Passed);
    assert_eq!(records[1].name, "nccl");
    assert_eq!(records[1].status, SmokeCheckStatus::Skipped);
}

#[test]
fn doctor_mpi_smoke_no_submit_renders_script_with_host_mpi_details() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(
        &compose,
        format!(
            r#"name: demo
services:
  mpi-app:
    image: docker://example.com/mpi:1
    command: /bin/true
    slurm:
      ntasks: 2
      mpi:
        type: pmix
        profile: openmpi
        implementation: openmpi
        expected_ranks: 2
        host_mpi:
          bind_paths:
            - /opt/mpi:/opt/mpi
          env:
            LD_LIBRARY_PATH: /opt/mpi/lib
slurm:
  cache_dir: {}
"#,
            tmpdir.path().join("cache").display()
        ),
    )
    .expect("compose");
    let srun = tmpdir.path().join("srun");
    write_executable(
        &srun,
        "#!/bin/sh\nif [ \"$1\" = \"--mpi=list\" ]; then printf 'MPI types are: pmi2 pmix pmix_v4\\n'; exit 0; fi\nexit 0\n",
    );
    let script_out = tmpdir.path().join("mpi-smoke.sbatch");
    let context = ResolvedContext {
        cwd: tmpdir.path().to_path_buf(),
        settings_path: None,
        settings_base_dir: None,
        selected_profile: None,
        compose_file: resolved_path(&compose),
        compose_input: None,
        compose_files: ResolvedValue {
            value: vec![compose.clone()],
            source: ValueSource::Cli,
        },
        cache_dir: ResolvedValue {
            value: tmpdir.path().join(".cache/hpc-compose"),
            source: ValueSource::Builtin,
        },
        login_host: None,
        login_user: None,
        remote_dir: None,
        ssh_opts: Vec::new(),
        cluster_profile: None,
        enroot_temp_dir: None,
        workspace: None,
        resource_profiles: BTreeMap::new(),
        binaries: binaries_with_srun(&srun),
        huggingface_cli_bin: "huggingface-cli".to_string(),
        interpolation_vars: BTreeMap::new(),
        interpolation_var_sources: BTreeMap::new(),
        watch: Default::default(),
        trust: Default::default(),
    };

    doctor_mpi_smoke(
        context,
        MpiSmokeOptions {
            format: Some(OutputFormat::Json),
            service_name: None,
            submit: false,
            script_out: Some(script_out.clone()),
            timeout_seconds: 1,
            quiet: false,
        },
    )
    .expect("doctor mpi smoke");
    let mode = fs::metadata(&script_out)
        .expect("script metadata")
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600, "explicit smoke scripts may contain secrets");
    let script = fs::read_to_string(script_out).expect("script");
    assert!(script.contains("expected_ranks=2"));
    assert!(script.contains("--mpi=pmix"));
    assert!(script.contains("HPC_COMPOSE_MPI_PROFILE=openmpi"));
    assert!(script.contains("/opt/mpi:/opt/mpi"));
    assert!(script.contains("LD_LIBRARY_PATH"));
    assert!(script.contains("mpi4py allreduce smoke"));
}

#[test]
fn temporary_smoke_script_is_private_and_cleans_up_on_early_error() {
    fn create_then_fail(created_path: &mut Option<PathBuf>) -> Result<()> {
        let script = SmokeScriptFile::temporary("cleanup-test", "#!/bin/sh\nsecret\n")?;
        *created_path = Some(script.path().to_path_buf());
        let mode = fs::metadata(script.path())
            .expect("temporary script metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "temporary smoke scripts must be owner-only");
        bail!("simulated submission failure")
    }

    let mut created_path = None;
    let error = create_then_fail(&mut created_path).expect_err("failure must propagate");
    assert!(error.to_string().contains("simulated submission failure"));
    let created_path = created_path.expect("temporary path recorded");
    let filename = created_path
        .file_name()
        .and_then(|name| name.to_str())
        .expect("temporary smoke filename");
    let unique = filename
        .strip_prefix(&format!(
            "hpc-compose-cleanup-test-smoke-{}-",
            std::process::id()
        ))
        .and_then(|value| value.strip_suffix(".sbatch"))
        .expect("temporary smoke filename format");
    let (nanos, counter) = unique.rsplit_once('-').expect("nanos and counter");
    nanos.parse::<u128>().expect("nanosecond timestamp");
    counter.parse::<u64>().expect("collision counter");
    assert!(
        !created_path.exists(),
        "temporary script guard must clean up during error unwinding"
    );
}

#[test]
fn mpi_profile_warnings_reports_incompatible_type_unadvertised_and_missing_install() {
    let installs = vec![MpiInstallationProfile {
        name: "mpich-4".to_string(),
        implementation: hpc_compose::spec::MpiImplementation::Mpich,
        version: Some("4.1".to_string()),
        ..Default::default()
    }];
    let warnings = mpi_profile_warnings(
        Some(MpiProfile::IntelMpi),
        "pmix",
        &["pmi2".to_string()],
        &installs,
    );
    assert_eq!(warnings.len(), 3, "{warnings:?}");
    assert!(warnings[0].contains("usually expects"));
    assert!(warnings[1].contains("not advertised by srun --mpi=list"));
    assert!(warnings[2].contains("no discovered MPI installation matches profile"));
}

#[test]
fn smoke_helpers_cover_status_parsing_gres_gpu_detection_and_error_paths() {
    assert_eq!(parse_smoke_check_status("unknown"), None);
    assert!(
        FabricCheckSelection::parse(Some("mpi, ,ucx"))
            .expect_err("empty entry")
            .to_string()
            .contains("empty entries")
    );

    let mut service = runtime_service("mpi-app", Some(mpi_config(Some(2))));
    let mut plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service.clone()],
    };
    assert!(!gpu_resources_requested(&service, &plan));
    service.slurm.gres = Some("tmp:10G, gpu:2".to_string());
    assert!(gpu_resources_requested(&service, &plan));
    service.slurm.gres = None;
    plan.slurm.gres = Some("gpu:a100:1".to_string());
    assert!(gpu_resources_requested(&service, &plan));

    let err = build_mpi_smoke_plan(&plan, "missing-svc", 2)
        .expect_err("missing service")
        .to_string();
    assert!(err.contains("missing-svc"), "{err}");

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_sbatch = tmpdir.path().join("no-such-sbatch");
    assert!(
        spawn_sbatch_wait(
            missing_sbatch.to_str().unwrap(),
            &tmpdir.path().join("probe.sbatch")
        )
        .expect_err("missing sbatch")
        .to_string()
        .contains("failed to run")
    );

    let fail_scancel = tmpdir.path().join("fail-scancel");
    write_executable(
        &fail_scancel,
        "#!/bin/sh\necho 'permission denied' >&2\nexit 1\n",
    );
    let note = cancel_timed_out_probe(
        fail_scancel.to_str().unwrap(),
        "Submitted batch job 555\n",
        true,
        "timed out",
    );
    assert!(note.contains("failed to cancel probe job 555"), "{note}");
    assert!(note.contains("permission denied"), "{note}");

    let missing_scancel = tmpdir.path().join("missing-scancel");
    let err_note = cancel_timed_out_probe(
        missing_scancel.to_str().unwrap(),
        "Submitted batch job 556\n",
        true,
        "timed out",
    );
    assert!(err_note.contains("failed to run"), "{err_note}");

    // read_smoke_service_log: missing file -> Ok(None), directory -> Err
    assert_eq!(
        read_smoke_service_log(tmpdir.path(), "Submitted batch job 777\n", "app").unwrap(),
        None
    );
    let log_path = crate::tracked_paths::latest_logs_dir(&crate::tracked_paths::runtime_job_root(
        tmpdir.path(),
        "777",
    ))
    .join(log_file_name_for_service("app"));
    fs::create_dir_all(&log_path).unwrap();
    assert!(read_smoke_service_log(tmpdir.path(), "Submitted batch job 777\n", "app").is_err());

    // Timeout with stderr lacking trailing newline inserts newline before cancel note.
    let slow_sbatch = tmpdir.path().join("slow-sbatch");
    write_executable(
        &slow_sbatch,
        "#!/bin/sh\nprintf 'Submitted batch job 888\\n'\nprintf 'partial stderr' >&2\nsleep 10\n",
    );
    let ok_scancel = tmpdir.path().join("ok-scancel");
    write_executable(&ok_scancel, "#!/bin/sh\nexit 0\n");
    let wait = WaitProgress::new(false, "timeout", Some(Duration::from_millis(50)));
    let res = run_sbatch_wait_until_with_drain(
        slow_sbatch.to_str().unwrap(),
        ok_scancel.to_str().unwrap(),
        &tmpdir.path().join("probe.sbatch"),
        Duration::from_millis(80),
        Duration::from_millis(200),
        &wait,
        || false,
    )
    .expect("timed out run");
    assert!(res.timed_out);
    assert!(
        res.stderr.contains("partial stderr\ntimed out"),
        "{}",
        res.stderr
    );
}

#[test]
fn doctor_mpi_and_fabric_smoke_text_and_submit_paths_render_all_sections() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).unwrap();
    let local_img = root.join("mpi.sqsh");
    fs::write(&local_img, "sqsh").unwrap();
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            r#"name: demo-smoke
slurm:
  cache_dir: {cache}
services:
  mpi-app:
    image: {img}
    command: /bin/true
    slurm:
      ntasks: 2
      mpi:
        type: pmi2
        profile: openmpi
        expected_ranks: 2
        host_mpi:
          bind_paths:
            - /opt/mpi:/opt/mpi
          env:
            LD_LIBRARY_PATH: /opt/mpi/lib
"#,
            cache = cache_dir.display(),
            img = local_img.display(),
        ),
    )
    .unwrap();

    let cluster_profile_path = root.join("cluster.toml");
    fs::write(
        &cluster_profile_path,
        r#"schema_version = 1

[[mpi_installations]]
name = "mpich-4"
implementation = "mpich"
version = "4.1"
"#,
    )
    .unwrap();

    let srun_ok = root.join("srun-ok");
    write_executable(
        &srun_ok,
        "#!/bin/sh\nif [ \"$1\" = \"--mpi=list\" ]; then printf 'MPI types are: pmix\\n'; exit 0; fi\nexit 0\n",
    );
    let srun_fail = root.join("srun-fail");
    write_executable(&srun_fail, "#!/bin/sh\nexit 1\n");
    let sbatch_ok = root.join("sbatch-ok");
    write_executable(
        &sbatch_ok,
        "#!/bin/sh\nprintf 'Submitted batch job 4242\\n'\nexit 0\n",
    );
    let sbatch_fail = root.join("sbatch-fail");
    write_executable(
        &sbatch_fail,
        "#!/bin/sh\nprintf 'Submitted batch job 4243\\n'\nexit 1\n",
    );
    let scancel = root.join("scancel");
    write_executable(&scancel, "#!/bin/sh\nexit 0\n");
    let enroot = root.join("enroot");
    write_executable(&enroot, "#!/bin/sh\nexit 0\n");

    let make_ctx = |srun: &Path, sbatch: &Path| {
        let mut binaries = binaries_with_srun(srun);
        binaries.enroot = resolved_string(&enroot.display().to_string());
        binaries.sbatch = resolved_string(&sbatch.display().to_string());
        binaries.scancel = resolved_string(&scancel.display().to_string());
        ResolvedContext {
            cwd: root.to_path_buf(),
            settings_path: None,
            settings_base_dir: None,
            selected_profile: None,
            compose_file: resolved_path(&compose),
            compose_input: None,
            compose_files: ResolvedValue {
                value: vec![compose.clone()],
                source: ValueSource::Cli,
            },
            cache_dir: ResolvedValue {
                value: cache_dir.clone(),
                source: ValueSource::Cli,
            },
            login_host: None,
            login_user: None,
            remote_dir: None,
            ssh_opts: Vec::new(),
            cluster_profile: Some(cluster_profile_path.clone()),
            enroot_temp_dir: None,
            workspace: None,
            resource_profiles: BTreeMap::new(),
            binaries,
            huggingface_cli_bin: "huggingface-cli".to_string(),
            interpolation_vars: BTreeMap::new(),
            interpolation_var_sources: BTreeMap::new(),
            watch: Default::default(),
            trust: Default::default(),
        }
    };

    // Text render-only MPI smoke without script_out and failing srun (advertised unavailable, discovered installs, warnings)
    doctor_mpi_smoke(
        make_ctx(&srun_fail, &sbatch_ok),
        MpiSmokeOptions {
            format: Some(OutputFormat::Text),
            service_name: None,
            submit: false,
            script_out: None,
            timeout_seconds: 5,
            quiet: false,
        },
    )
    .expect("mpi smoke text render-only");

    // Text render-only Fabric smoke without script_out and failing srun
    doctor_fabric_smoke(
        make_ctx(&srun_fail, &sbatch_ok),
        FabricSmokeOptions {
            format: Some(OutputFormat::Text),
            service_name: None,
            checks: None,
            submit: false,
            script_out: None,
            timeout_seconds: 5,
            quiet: false,
        },
    )
    .expect("fabric smoke text render-only");

    // Submitted Fabric smoke with explicit script_out and working srun/sbatch
    let fabric_script = root.join("fabric.sbatch");
    doctor_fabric_smoke(
        make_ctx(&srun_ok, &sbatch_ok),
        FabricSmokeOptions {
            format: Some(OutputFormat::Text),
            service_name: None,
            checks: Some("mpi,ucx".to_string()),
            submit: true,
            script_out: Some(fabric_script),
            timeout_seconds: 5,
            quiet: false,
        },
    )
    .expect("fabric smoke submit success");

    // Submitted MPI smoke with explicit script_out and failing sbatch returns EnvironmentError (exit 3)
    let mpi_script = root.join("mpi.sbatch");
    let err = doctor_mpi_smoke(
        make_ctx(&srun_ok, &sbatch_fail),
        MpiSmokeOptions {
            format: Some(OutputFormat::Text),
            service_name: None,
            submit: true,
            script_out: Some(mpi_script),
            timeout_seconds: 5,
            quiet: false,
        },
    )
    .expect_err("mpi smoke submit failure");
    assert_eq!(crate::exit::exit_code_for(&err), 3);
}
