use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use super::table::Cell;
use super::*;
use crate::cache::observation::{
    artifact_presence, rebuild_reason as cache_rebuild_reason, reuse_expectation,
};
use crate::commands::{run_command, run_command_with_file};
use crate::shell_quote::quote_if_needed_for_display;
use crate::spec::RuntimeBackend;
use crate::tracked_paths::log_file_name_for_service;
use hpc_compose::cache::{CacheEntryKind, CacheEntryManifest};
use hpc_compose::cli::{
    AuthoringCommand, CacheCommands, Commands, HoldOnExit, LifecycleCommand, OutputFormat,
    RemoteInstallMode, RuntimeLaunchArgs, StatsOutputFormat, SubmissionCommand, WatchMode,
};
use hpc_compose::context::ValueSource;
use hpc_compose::diagnostics::Report;
use hpc_compose::job::{
    ArtifactExportReport, ArtifactManifest, BatchLogStatus, CleanupJobReport, CleanupReport,
    CollectorCoverage, CollectorCoverageScope, CollectorCoverageSummary, CollectorStatus,
    CpuNodeSample, CpuSnapshot, CpuSummary, GpuDeviceSample, GpuProcessSample, GpuSnapshot,
    JobInventoryEntry, JobInventoryScan, JobMatrixReport, JobMatrixRow, PsSnapshot,
    QueueDiagnostics, SamplerSnapshot, SchedulerSource, SchedulerStatus, ServiceAssertionStatus,
    ServiceLogStatus, StatsSnapshot, StatusSnapshot, StatusVerificationCheck,
    StatusVerificationReport, StepStats, SubmissionBackend, SubmissionKind, SubmissionRecord,
    WatchOutcome, WatchdogSnapshot, WatchdogStatus,
};
use hpc_compose::planner::{
    ExecutionSpec, ImageSource, PreparedImageSpec, ServicePlacement, ServicePlacementMode,
};
use hpc_compose::prepare::{ArtifactAction, PrepareSummary};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService, base_image_path_for_backend};
use hpc_compose::spec::{
    DependencyCondition, ReadinessSpec, ServiceDependency, ServiceFailurePolicy,
    ServiceSlurmConfig, SlurmConfig,
};
use hpc_compose::term::StyleContext;

#[test]
fn pretty_json_boundary_preserves_serde_shape_and_trailing_newline_policy() {
    let value = serde_json::json!({"schema_version": 1, "items": ["a", "b"]});
    let expected = serde_json::to_string_pretty(&value).expect("serde baseline");
    let actual = to_pretty_json(&value).expect("output boundary");
    assert_eq!(actual.as_bytes(), expected.as_bytes());
    assert!(!actual.ends_with('\n'), "printing owns the single newline");
}

#[test]
fn common_output_format_resolution_preserves_defaults_and_json_precedence() {
    assert_eq!(resolve_output_format(None), OutputFormat::Text);
    assert_eq!(
        resolve_output_format(Some(OutputFormat::Text)),
        OutputFormat::Text
    );
    assert_eq!(
        resolve_output_format(Some(OutputFormat::Json)),
        OutputFormat::Json
    );

    assert_eq!(resolve_stats_output_format(None), StatsOutputFormat::Text);
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Text)),
        StatsOutputFormat::Text
    );
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Json)),
        StatsOutputFormat::Json
    );
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Csv)),
        StatsOutputFormat::Csv
    );
}

fn rust_sources_under(root: &Path) -> Vec<PathBuf> {
    let mut sources = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).expect("read source directory") {
            let path = entry.expect("read source entry").path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                sources.push(path);
            }
        }
    }
    sources
}

fn production_prefix(source: &str) -> &str {
    source
        .split_once("\n#[cfg(test)]\nmod tests")
        .map_or(source, |(production, _)| production)
}

#[test]
fn command_json_uses_the_output_serialization_boundary() {
    let commands = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/commands");
    let offenders: Vec<_> = rust_sources_under(&commands)
        .into_iter()
        .filter(|path| path.file_name().and_then(|name| name.to_str()) != Some("tests.rs"))
        .filter(|path| {
            let source = fs::read_to_string(path).expect("read command source");
            production_prefix(&source).contains("serde_json::to_string_pretty")
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "command handlers must use output::to_pretty_json: {offenders:?}"
    );
}

#[test]
fn runtime_children_use_explicit_dependencies() {
    let runtime = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/commands/runtime");
    let offenders: Vec<_> = rust_sources_under(&runtime)
        .into_iter()
        .filter(|path| {
            !matches!(
                path.file_name().and_then(|name| name.to_str()),
                Some("mod.rs" | "tests.rs")
            )
        })
        .filter(|path| {
            let source = fs::read_to_string(path).expect("read runtime source");
            production_prefix(&source).contains("use super::*;")
        })
        .collect();
    assert!(
        offenders.is_empty(),
        "runtime command modules must name parent dependencies: {offenders:?}"
    );

    let facade = fs::read_to_string(runtime.join("mod.rs")).expect("read runtime facade");
    assert!(
        !facade.contains("pub(super) use"),
        "runtime facade must not expose a hidden mega-prelude"
    );
}

fn runtime_service(
    source: ImageSource,
    runtime_image: PathBuf,
    prepare: Option<PreparedImageSpec>,
) -> hpc_compose::runtime_plan::RuntimeService {
    hpc_compose::runtime_plan::RuntimeService {
        read_only: false,
        name: "svc/name".into(),
        runtime_image,
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare,
        source,
    }
}

fn write_script(path: &Path, body: &str) {
    fs::write(path, body).expect("write script");
    let mut perms = fs::metadata(path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

fn strip_ansi(text: &str) -> String {
    super::layout::strip_ansi_escapes(text).into_owned()
}

fn write_fake_enroot(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("fake-enroot.sh");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
cmd="${1:-}"
shift || true
case "$cmd" in
  import)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output) output="$2"; shift 2 ;;
        *) shift ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  create)
    name=""
    while (($#)); do
      case "$1" in
        -n|--name) name="$2"; shift 2 ;;
        -f|--force) shift ;;
        *) shift ;;
      esac
    done
    mkdir -p "$ENROOT_DATA_PATH/$name"
    ;;
  start) exit 0 ;;
  export)
    output=""
    while (($#)); do
      case "$1" in
        -o|--output) output="$2"; shift 2 ;;
        -f|--force) shift ;;
        *) shift ;;
      esac
    done
    mkdir -p "$(dirname "$output")"
    touch "$output"
    ;;
  remove) exit 0 ;;
esac
"#,
    );
    path
}

fn write_fake_sbatch(tmpdir: &Path, success: bool) -> PathBuf {
    let path = tmpdir.join(if success { "sbatch-ok" } else { "sbatch-fail" });
    let body = if success {
        "#!/bin/bash\nset -euo pipefail\necho 'Submitted batch job 54321'\n"
    } else {
        "#!/bin/bash\nset -euo pipefail\necho 'boom' >&2\nexit 2\n"
    };
    write_script(&path, body);
    path
}

fn write_fake_srun(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        "#!/bin/bash\nset -euo pipefail\nif [[ \"${1:-}\" == \"--help\" ]]; then echo 'usage --container-image'; fi\n",
    );
    path
}

fn write_compose(tmpdir: &Path, body: &str) -> PathBuf {
    let path = tmpdir.join("compose.yaml");
    fs::write(&path, body).expect("compose");
    path
}

fn safe_cache_dir() -> tempfile::TempDir {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&root).expect("cache root");
    tempfile::Builder::new()
        .prefix("case-")
        .tempdir_in(root)
        .expect("cache tempdir")
}

fn write_valid_compose(tmpdir: &Path, cache_dir: &Path) -> PathBuf {
    fs::create_dir_all(tmpdir.join("app")).expect("app");
    fs::write(tmpdir.join("app/main.py"), "print('hi')\n").expect("main.py");
    write_compose(
        tmpdir,
        &format!(
            r#"
name: demo
slurm:
  cache_dir: {}
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - -m
      - main
    prepare:
      commands:
        - pip install click
"#,
            cache_dir.display()
        ),
    )
}

fn submission_record(tmpdir: &Path, plan: &RuntimePlan, job_id: &str) -> SubmissionRecord {
    hpc_compose::job::build_submission_record(
        &tmpdir.join("compose.yaml"),
        tmpdir,
        &tmpdir.join("job.sbatch"),
        plan,
        job_id,
    )
    .expect("record")
}

fn sample_step() -> StepStats {
    let mut alloc_tres_map = BTreeMap::new();
    alloc_tres_map.insert("gres/gpu".into(), "1".into());
    let mut usage_tres_map = BTreeMap::new();
    usage_tres_map.insert("gres/gpuutil".into(), "87".into());
    usage_tres_map.insert("gres/gpumem".into(), "4096M".into());
    StepStats {
        step_id: "12345.0".into(),
        ntasks: "1".into(),
        ave_cpu: "00:00:03".into(),
        ave_rss: "128M".into(),
        max_rss: "256M".into(),
        alloc_tres: "cpu=1,gres/gpu=1".into(),
        tres_usage_in_ave: "cpu=00:00:03,gres/gpuutil=87,gres/gpumem=4096M".into(),
        alloc_tres_map,
        usage_tres_in_ave_map: usage_tres_map,
        gpu_count: Some("1".into()),
        gpu_util: Some("87".into()),
        gpu_mem: Some("4096M".into()),
    }
}

#[test]
fn readiness_cell_reports_failed_only_for_a_failed_probe() {
    let row = |configured: Option<bool>, healthy: Option<bool>| ServiceLogStatus {
        readiness_configured: configured,
        healthy,
        ..sample_service_status(PathBuf::from("/tmp/svc.log"))
    };
    let cases = [
        // (configured, healthy, terminal) -> expected cell
        ((Some(true), Some(true), true), Cell::success("passed")),
        ((Some(true), Some(false), true), Cell::danger("failed")),
        // While the job runs, "not healthy yet" is still probing.
        ((Some(true), Some(false), false), Cell::warning("waiting")),
        // A finished job whose probe never reported has no evidence of failure.
        ((Some(true), None, true), Cell::muted("unchecked")),
        ((Some(true), None, false), Cell::warning("waiting")),
        ((Some(false), Some(false), true), Cell::placeholder()),
        ((None, None, true), Cell::placeholder()),
    ];
    for ((configured, healthy, terminal), expected) in cases {
        assert_eq!(
            readiness_cell(&row(configured, healthy), terminal),
            expected,
            "configured={configured:?} healthy={healthy:?} terminal={terminal}"
        );
    }
}

fn sample_service_status(path: PathBuf) -> ServiceLogStatus {
    ServiceLogStatus {
        service_name: "svc/name".into(),
        path,
        present: false,
        updated_at: None,
        updated_age_seconds: None,
        log_path: None,
        step_name: None,
        launch_index: None,
        launcher_pid: None,
        healthy: None,
        completed_successfully: None,
        readiness_configured: None,
        status: None,
        failure_policy_mode: None,
        restart_count: None,
        max_restarts: None,
        window_seconds: None,
        max_restarts_in_window: None,
        restart_failures_in_window: None,
        last_exit_code: None,
        started_at: None,
        ready_at: None,
        finished_at: None,
        stop_reason: None,
        duration_seconds: None,
        assertions: None,
        placement_mode: None,
        nodes: None,
        ntasks: None,
        ntasks_per_node: None,
        nodelist: None,
    }
}

#[test]
fn yes_no_helper_covers_both_variants() {
    assert_eq!(yes_no(true), "yes");
    assert_eq!(yes_no(false), "no");
}

#[test]
fn cache_artifact_state_observes_path_presence() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("artifact.sqsh");

    assert_eq!(
        artifact_presence(&artifact).cache_state_label(),
        "cache miss"
    );
    fs::write(&artifact, "artifact").expect("artifact");
    assert_eq!(
        artifact_presence(&artifact).cache_state_label(),
        "cache hit"
    );
    fs::remove_file(&artifact).expect("remove artifact");
    assert_eq!(
        artifact_presence(&artifact).cache_state_label(),
        "cache miss"
    );
}

#[test]
fn sanitize_service_log_file_name_work() {
    assert_eq!(
        log_file_name_for_service("svc/name.with spaces"),
        "svc_x2f_name_x2e_with_x20_spaces.log"
    );
}

#[test]
fn run_diagnosis_names_who_cancelled_the_job_from_the_attributed_state() {
    let status = hpc_compose::job::SchedulerStatus {
        state: "CANCELLED".into(),
        source: hpc_compose::job::SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: Some("CANCELLED by 0".into()),
    };
    let diagnosis = diagnose_tracked_run(
        status.attributed_state(),
        None,
        None,
        "777",
        DiagnosisContext::Live(""),
    )
    .expect("cancel diagnosis");
    assert!(
        diagnosis.likely_cause.contains("cancelled by uid 0"),
        "{}",
        diagnosis.likely_cause
    );

    let mut out = Vec::new();
    write_run_diagnosis(
        &mut out,
        &StyleContext::plain(),
        status.attributed_state(),
        None,
        None,
        "777",
        DiagnosisContext::Live(" -f compose.yaml"),
    )
    .expect("diagnosis section");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("cancelled by uid 0"), "{text}");
}

#[test]
fn detach_summary_names_where_the_job_runs_and_keeps_the_command_context() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let mut record = submission_record(tmpdir.path(), &plan, "12345");
    let context = " -f 'specs/compose.yaml' --settings-file 'site.toml' --profile 'gpu'";

    let slurm = detach_summary_lines(&StyleContext::plain(), &record, "PENDING", context);
    assert!(
        slurm[0].ends_with("job 12345 is still PENDING on the cluster"),
        "{slurm:?}"
    );
    let target = format!("{context} --job-id 12345");
    assert!(
        slurm[1].ends_with(&format!("hpc-compose watch{target}")),
        "{slurm:?}"
    );
    assert!(
        slurm[2].ends_with(&format!("hpc-compose logs{target} --follow")),
        "{slurm:?}"
    );
    assert!(
        slurm[3].ends_with(&format!("hpc-compose cancel{target}")),
        "{slurm:?}"
    );

    record.backend = hpc_compose::job::SubmissionBackend::Local;
    let local = detach_summary_lines(&StyleContext::plain(), &record, "RUNNING", context);
    assert!(
        local[0].ends_with("job 12345 is still RUNNING locally"),
        "{local:?}"
    );
    assert!(!local[0].contains("cluster"), "{local:?}");
}

#[test]
fn finish_watch_requires_a_terminal_scheduler_result() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = submission_record(tmpdir.path(), &plan, "12345");
    finish_watch(
        &record,
        WatchOutcome::Completed(hpc_compose::job::SchedulerStatus {
            state: "COMPLETED".into(),
            source: hpc_compose::job::SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        }),
        " -f compose.yaml",
    )
    .expect("completed watch");

    let err = finish_watch(
        &record,
        WatchOutcome::Unknown(hpc_compose::job::SchedulerStatus {
            state: "unknown".into(),
            source: hpc_compose::job::SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some("scheduler tools were unavailable".into()),
        }),
        " -f compose.yaml",
    )
    .expect_err("unknown watch should fail");
    assert!(err.to_string().contains("could not be tracked"));
    assert!(err.to_string().contains("scheduler tools were unavailable"));
}

#[test]
fn failed_service_hint_skips_services_stopped_on_purpose() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let state_path = hpc_compose::job::state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");

    // A companion stopped after a `complete_on` trigger exits 143 from SIGTERM.
    fs::write(
        &state_path,
        r#"{"services":[{"service_name":"server","last_exit_code":143,"stop_reason":"completed_trigger"},{"service_name":"client","last_exit_code":0,"stop_reason":null}]}"#,
    )
    .expect("state");
    assert_eq!(failed_service_hint(&record), None);

    // The same exit code without a stop reason is a real failure.
    fs::write(
        &state_path,
        r#"{"services":[{"service_name":"server","last_exit_code":143,"stop_reason":null},{"service_name":"client","last_exit_code":0}]}"#,
    )
    .expect("state");
    assert_eq!(
        failed_service_hint(&record),
        Some(("server".to_string(), Some(143)))
    );
}

fn commit_prepared_image(service: &RuntimeService) {
    let prepare = service.prepare.as_ref().expect("prepare");
    crate::cache::upsert_prepared_manifest(
        &service.runtime_image,
        &service.name,
        &service.source,
        &crate::runtime_plan::prepared_image_cache_key(service, prepare, RuntimeBackend::Pyxis),
        prepare,
    )
    .expect("prepared manifest");
}

#[test]
fn runtime_cache_state_covers_prepare_and_local_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_sqsh = tmpdir.path().join("local.sqsh");
    let local_sif = tmpdir.path().join("local.sif");
    let remote_sqsh = tmpdir.path().join("remote.sqsh");
    std::fs::write(&local_sqsh, "x").expect("local");
    std::fs::write(&local_sif, "x").expect("local sif");
    std::fs::write(&remote_sqsh, "x").expect("remote");

    let with_forced_prepare = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        remote_sqsh.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    assert_eq!(
        reuse_expectation(&with_forced_prepare, RuntimeBackend::Pyxis).label(),
        "rebuild on prepare"
    );

    let forced_with_missing_artifact = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("forced-missing.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    assert_eq!(
        reuse_expectation(&forced_with_missing_artifact, RuntimeBackend::Pyxis).label(),
        "rebuild on prepare"
    );

    let with_cached_prepare = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        remote_sqsh.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    commit_prepared_image(&with_cached_prepare);
    assert_eq!(
        reuse_expectation(&with_cached_prepare, RuntimeBackend::Pyxis).label(),
        "cache hit"
    );

    let missing_prepare = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("prepared-missing.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    assert_eq!(
        reuse_expectation(&missing_prepare, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );

    let prepared_local_with_missing_source = runtime_service(
        ImageSource::LocalSif(tmpdir.path().join("missing-source.sif")),
        remote_sqsh.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    assert_eq!(
        reuse_expectation(&prepared_local_with_missing_source, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );

    let local_present = runtime_service(
        ImageSource::LocalSqsh(local_sqsh.clone()),
        tmpdir.path().join("unused-runtime.sqsh"),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_present, RuntimeBackend::Pyxis).label(),
        "local image present"
    );

    let local_missing = runtime_service(
        ImageSource::LocalSqsh(tmpdir.path().join("missing.sqsh")),
        remote_sqsh.clone(),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_missing, RuntimeBackend::Pyxis).label(),
        "local image missing"
    );

    let local_sif_present = runtime_service(
        ImageSource::LocalSif(local_sif),
        tmpdir.path().join("unused-runtime.sif"),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_sif_present, RuntimeBackend::Pyxis).label(),
        "local image present"
    );

    let local_sif_missing = runtime_service(
        ImageSource::LocalSif(tmpdir.path().join("missing.sif")),
        remote_sqsh.clone(),
        None,
    );
    assert_eq!(
        reuse_expectation(&local_sif_missing, RuntimeBackend::Pyxis).label(),
        "local image missing"
    );

    let remote_present = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        remote_sqsh.clone(),
        None,
    );
    assert_eq!(
        reuse_expectation(&remote_present, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );
    crate::cache::upsert_base_manifest(
        &remote_sqsh,
        &remote_present.name,
        &remote_present.source,
        &crate::runtime_plan::base_image_cache_key(&remote_present),
    )
    .expect("base manifest");
    assert_eq!(
        reuse_expectation(&remote_present, RuntimeBackend::Pyxis).label(),
        "cache hit"
    );

    let remote_missing = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("missing-remote.sqsh"),
        None,
    );
    assert_eq!(
        reuse_expectation(&remote_missing, RuntimeBackend::Pyxis).label(),
        "cache miss"
    );

    let host = runtime_service(ImageSource::Host, remote_sqsh, None);
    assert_eq!(
        reuse_expectation(&host, RuntimeBackend::Pyxis).label(),
        "host runtime"
    );
}

#[test]
fn service_names_collect_in_order() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            runtime_service(
                ImageSource::Remote("docker://redis:7".into()),
                PathBuf::from("/cache/a.sqsh"),
                None,
            ),
            hpc_compose::runtime_plan::RuntimeService {
                name: "worker".into(),
                ..runtime_service(
                    ImageSource::Remote("docker://python:3.11-slim".into()),
                    PathBuf::from("/cache/b.sqsh"),
                    None,
                )
            },
        ],
    };
    assert_eq!(service_names(&plan), vec!["svc/name", "worker"]);
}

#[test]
fn render_from_path_reports_the_missing_compose_file() {
    let path = Path::new("/definitely/missing/compose.yaml");
    let err = crate::commands::load::load_runtime_plan_from_path(path)
        .and_then(|runtime| hpc_compose::render::render_script(&runtime))
        .expect_err("missing");
    assert!(err.to_string().contains("/definitely/missing/compose.yaml"));
}

#[test]
fn print_helpers_cover_manifest_and_summary_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let runtime_image = tmpdir.path().join("prepared.sqsh");
    std::fs::write(&runtime_image, "x").expect("runtime");
    let local_sqsh = tmpdir.path().join("local.sqsh");
    std::fs::write(&local_sqsh, "x").expect("local");
    let manifest = CacheEntryManifest {
        kind: CacheEntryKind::Prepared,
        artifact_path: runtime_image.display().to_string(),
        service_names: vec!["svc/name".into()],
        cache_key: "key".into(),
        source_image: "docker://redis:7".into(),
        registry: Some("registry-1.docker.io".into()),
        prepare_commands: Vec::new(),
        prepare_env: Vec::new(),
        prepare_root: Some(true),
        prepare_mounts: Vec::new(),
        force_rebuild_due_to_mounts: false,
        created_at: 1,
        last_used_at: 1,
        tool_version: "0.1.0".into(),
        uri: None,
        revision: None,
        content_digest: None,
        registry_digest: None,
        base_content_digest: None,
        prepare_recipe_sha256: None,
        verification: None,
    };
    let service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        runtime_image.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service.clone()],
    };
    let local_plan = RuntimePlan {
        name: "local-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::LocalSqsh(local_sqsh.clone()),
            local_sqsh,
            None,
        )],
    };
    let base_path = base_image_path_for_backend(&plan.cache_dir, &service, plan.runtime.backend);
    let report = CacheInspectReport {
        schema_version: OUTPUT_SCHEMA_VERSION,
        cache_dir: plan.cache_dir.clone(),
        services: vec![CacheInspectService {
            service_name: service.name.clone(),
            source_image: "docker://redis:7".into(),
            base_registry: Some("registry-1.docker.io".into()),
            base_artifact: Some(CacheArtifactInspect {
                path: base_path.clone(),
                artifact_present: false,
                artifact_size_bytes: None,
                manifest_path: hpc_compose::cache::manifest_path_for(&base_path),
                manifest: None,
            }),
            runtime_artifact: CacheArtifactInspect {
                path: runtime_image.clone(),
                artifact_present: true,
                artifact_size_bytes: Some(1),
                manifest_path: hpc_compose::cache::manifest_path_for(&runtime_image),
                manifest: Some(manifest),
            },
            current_reuse_expectation: "rebuild on prepare".into(),
            note: Some(
                "this service rebuilds on prepare because prepare.mounts are present".into(),
            ),
        }],
    };
    let empty_report = CacheInspectReport {
        schema_version: OUTPUT_SCHEMA_VERSION,
        cache_dir: plan.cache_dir.clone(),
        services: Vec::new(),
    };

    print_report("Preflight", &Report::default(), false);
    print_report(
        "Preflight",
        &Report {
            items: vec![hpc_compose::diagnostics::Item {
                level: hpc_compose::diagnostics::Level::Warn,
                contextual: false,
                kind: None,
                message: "warn".into(),
                remediation: None,
            }],
            ..Report::default()
        },
        false,
    );
    print_prepare_summary(&PrepareSummary {
        services: vec![hpc_compose::prepare::ServicePrepareResult {
            service_name: service.name.clone(),
            base_image: Some(hpc_compose::prepare::ArtifactStatus {
                path: tmpdir.path().join("base.sqsh"),
                action: ArtifactAction::Built,
                note: None,
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: None,
            }),
            runtime_image: hpc_compose::prepare::ArtifactStatus {
                path: runtime_image.clone(),
                action: ArtifactAction::Reused,
                note: Some("cached".into()),
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: None,
            },
        }],
    });
    print_plan_inspect(&PlanInspection::new(&plan, &BTreeSet::new())).expect("print plan inspect");
    print_plan_inspect(&PlanInspection::new(&local_plan, &BTreeSet::new()))
        .expect("print local plan inspect");
    print_cache_inspect(&report).expect("inspect");
    print_cache_inspect(&empty_report).expect("inspect filtered");
    print_prune_result(tmpdir.path(), &[]);
    print_prune_result(tmpdir.path(), std::slice::from_ref(&runtime_image));
    print_submit_result(
        &SubmitResult {
            plan: &plan,
            script_path: Path::new("/tmp/job.sbatch"),
            record: None,
            tracked_metadata_path: None,
            verb: "submitted",
            command_context: "",
        },
        false,
    )
    .expect("untracked submit result");
    assert_eq!(source_image_display(&service.source), "docker://redis:7");
    assert_eq!(
        source_image_display(&ImageSource::LocalSqsh(PathBuf::from("/tmp/local.sqsh"))),
        "/tmp/local.sqsh"
    );
}

#[test]
fn stats_snapshot_surfaces_cpu_nodes_and_multi_node_summary() {
    let cpu = CpuSnapshot {
        sampled_at: "2026-04-05T10:00:10Z".into(),
        nodes: vec![
            CpuNodeSample {
                node: Some("node01".into()),
                cpu_util_pct: Some(40.0),
                core_count: Some(64),
                loadavg_1m: Some(12.5),
            },
            CpuNodeSample {
                node: Some("node02".into()),
                cpu_util_pct: Some(60.0),
                core_count: Some(32),
                loadavg_1m: Some(8.0),
            },
        ],
        summary: CpuSummary {
            node_count: 2,
            mean_util_pct: Some(50.0),
            max_util_pct: Some(60.0),
            total_core_count: Some(96),
        },
    };
    let stats = StatsSnapshot {
        job_id: "12345".into(),
        record: None,
        metrics_dir: None,
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        available: true,
        reason: None,
        source: "sampler".into(),
        notes: vec![],
        sampler: Some(SamplerSnapshot {
            interval_seconds: 5,
            collectors: vec![],
            gpu: None,
            slurm: None,
            cpu: Some(cpu),
        }),
        steps: vec![],
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
    };

    let mut stats_out = Vec::new();
    write_stats_snapshot(&mut stats_out, &StyleContext::plain(), &stats).expect("stats");
    let text = String::from_utf8(stats_out).expect("utf8");
    let lines = normalized_lines(&text);
    for expected in [
        "CPU snapshot 2026-04-05T10:00:10Z",
        "NODE UTIL CORES LOAD 1M",
        "node01 40.0% 64 12.50",
        "node02 60.0% 32 8.00",
        "2 nodes mean util 50.0% max util 60.0% 96 cores",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{text}"
        );
    }

    let mut jsonl_out = Vec::new();
    write_stats_snapshot_jsonl(&mut jsonl_out, &stats).expect("jsonl");
    let jsonl = String::from_utf8(jsonl_out).expect("utf8");
    assert!(jsonl.contains("\"record_type\":\"cpu_node\""));
    assert!(jsonl.contains("\"record_type\":\"cpu_summary\""));
    assert!(jsonl.contains("\"cpu_util_pct\":40.0"));

    // stats --format json (serde) exposes the new nested cpu fields.
    let json = serde_json::to_value(&stats).expect("json");
    let summary = &json["sampler"]["cpu"]["summary"];
    assert_eq!(summary["mean_util_pct"], 50.0);
    assert_eq!(summary["total_core_count"], 96);
    assert_eq!(json["sampler"]["cpu"]["nodes"][0]["core_count"], 64);
}

/// A stats snapshot of a finished run that carries nothing but the given
/// run summary, per-phase report and sampler snapshot.
fn stats_snapshot_of(
    summary: Option<hpc_compose::job::RunTelemetrySummary>,
    phases: Option<hpc_compose::job::PhaseTelemetryReport>,
    sampler: Option<SamplerSnapshot>,
) -> StatsSnapshot {
    StatsSnapshot {
        job_id: "12345".into(),
        record: None,
        metrics_dir: None,
        scheduler: SchedulerStatus {
            state: "COMPLETED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: None,
        },
        available: true,
        reason: None,
        source: "sampler".into(),
        notes: vec![],
        sampler,
        steps: vec![],
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary,
        phases,
        host_facts: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
    }
}

fn stats_text(snapshot: &StatsSnapshot, style: &StyleContext) -> String {
    let mut out = Vec::new();
    write_stats_snapshot(&mut out, style, snapshot).expect("stats");
    String::from_utf8(out).expect("utf8")
}

/// Run summary of a 55-minute run on eight GPUs: 8975 GPU-seconds idle and
/// 1523.2538 Wh, with the given fields added or replaced.
fn run_summary_with(fields: serde_json::Value) -> hpc_compose::job::RunTelemetrySummary {
    let mut summary = serde_json::json!({
        "observed_seconds": 3197.5,
        "uncovered_seconds": 112.5,
        "coverage_ratio": 0.97,
        "idle_gpu_seconds": 8975.0,
        "idle_gpu_threshold_pct": 5.0,
        "idle_gpu_basis": "observed_gpu_intervals",
        "gpu_energy_joules": 5_483_713.75,
        "gpu_energy_wh": 1523.2538,
        "gpu_power_mean_w": 214.88,
        "wall_seconds": 3309
    });
    for (key, value) in fields.as_object().expect("fields object") {
        summary[key.as_str()] = value.clone();
    }
    serde_json::from_value(summary).expect("run summary")
}

/// Sampler snapshot whose only collector is a GPU collector with the given
/// node scope and node counts.
fn sampler_with_gpu_collector(
    scope: CollectorCoverageScope,
    expected_nodes: u32,
    observed_nodes: u32,
) -> SamplerSnapshot {
    SamplerSnapshot {
        interval_seconds: 5,
        collectors: vec![CollectorStatus {
            name: "gpu".into(),
            enabled: true,
            available: true,
            note: None,
            last_sampled_at: Some("2026-04-05T10:00:10Z".into()),
            coverage: Some(CollectorCoverage {
                scope,
                expected_nodes,
                observed_nodes,
                degraded: observed_nodes < expected_nodes,
                currently_degraded: None,
                degraded_ticks: None,
                reason: None,
            }),
        }],
        gpu: None,
        slurm: None,
        cpu: None,
    }
}

#[test]
fn stats_process_table_names_a_gpu_by_its_index_on_the_node_and_keeps_the_uuid_otherwise() {
    let device = |node: &str, index: Option<&str>, uuid: &str| GpuDeviceSample {
        node: Some(node.into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        vendor: None,
        device_kind: None,
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: index.map(Into::into),
        uuid: Some(uuid.into()),
        name: Some("A100".into()),
        utilization_gpu: Some("87".into()),
        utilization_memory: Some("73".into()),
        memory_used_mib: Some("4096".into()),
        memory_total_mib: Some("8192".into()),
        temperature_c: Some("55".into()),
        power_draw_w: Some("220".into()),
        power_limit_w: Some("300".into()),
    };
    let process = |pid: &str, node: &str, gpu_uuid: Option<&str>| GpuProcessSample {
        node: Some(node.into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        gpu_uuid: gpu_uuid.map(Into::into),
        pid: Some(pid.into()),
        process_name: Some("python".into()),
        used_memory_mib: Some("2048".into()),
    };
    let snapshot = stats_snapshot_of(
        None,
        None,
        Some(SamplerSnapshot {
            interval_seconds: 5,
            collectors: vec![],
            gpu: Some(GpuSnapshot {
                sampled_at: "2026-04-05T10:00:10Z".into(),
                nodes: vec![],
                gpus: vec![
                    device("node01", Some("2"), "GPU-aaaa"),
                    device("node02", Some("0"), "GPU-bbbb"),
                    device("node02", None, "GPU-cccc"),
                    device("node02", Some(" "), "GPU-eeee"),
                ],
                processes: vec![
                    process("101", "node01", Some("GPU-aaaa")),
                    process("102", "node02", Some("GPU-bbbb")),
                    // The UUID of a device on another node names no GPU here.
                    process("103", "node02", Some("GPU-aaaa")),
                    // Devices that recorded no index (or a blank one).
                    process("104", "node02", Some("GPU-cccc")),
                    process("105", "node02", Some("GPU-eeee")),
                    // No sampled device carries this UUID.
                    process("106", "node02", Some("GPU-dddd")),
                    process("107", "node02", None),
                ],
            }),
            slurm: None,
            cpu: None,
        }),
    );
    let text = stats_text(&snapshot, &StyleContext::plain());
    let lines = normalized_lines(&text);
    for expected in [
        "PID PROCESS SERVICE GPU MEMORY",
        "101 python - GPU 2 2048 MiB",
        "102 python - GPU 0 2048 MiB",
        "103 python - GPU-aaaa 2048 MiB",
        "104 python - GPU-cccc 2048 MiB",
        "105 python - GPU-eeee 2048 MiB",
        "106 python - GPU-dddd 2048 MiB",
        "107 python - - 2048 MiB",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{text}"
        );
    }

    // The machine-readable forms keep the UUID.
    let json = serde_json::to_value(&snapshot).expect("json");
    let processes = json["sampler"]["gpu"]["processes"]
        .as_array()
        .expect("processes");
    assert_eq!(processes[0]["gpu_uuid"], "GPU-aaaa");
    assert_eq!(processes[1]["gpu_uuid"], "GPU-bbbb");
    assert!(!json.to_string().contains("GPU 2"));
    let mut jsonl_out = Vec::new();
    write_stats_snapshot_jsonl(&mut jsonl_out, &snapshot).expect("jsonl");
    let jsonl = String::from_utf8(jsonl_out).expect("utf8");
    let process_rows: Vec<serde_json::Value> = jsonl
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|row| row["record_type"] == "gpu_process")
        .collect();
    assert_eq!(process_rows.len(), 7);
    assert_eq!(process_rows[0]["process"]["gpu_uuid"], "GPU-aaaa");
    assert_eq!(process_rows[1]["process"]["gpu_uuid"], "GPU-bbbb");
    assert!(
        !jsonl.contains("GPU 2") && !jsonl.contains("GPU 0"),
        "{jsonl}"
    );
}

#[test]
fn stats_summary_names_telemetry_uptime_and_prints_durations_and_gpu_time_in_the_shared_style() {
    let complete = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 3310.0,
            "uncovered_seconds": 0.0,
            "coverage_ratio": 1.0,
            "allocation_evidence": "complete"
        }))),
        None,
        None,
    );
    let text = stats_text(&complete, &StyleContext::plain());
    assert_eq!(
        kv_value(&text, "telemetry uptime").as_deref(),
        Some("100.0% (55m 10s observed, 0s not observed; complete (no gaps))"),
        "{text}"
    );
    // GPU time (GPU count x time) reads in its natural unit, and a complete
    // total is stated plainly without raw internal basis strings (`ANA-13`).
    assert_eq!(
        kv_value(&text, "GPU idle").as_deref(),
        Some("2.5 GPU-h (GPU busy <= 5%)"),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "GPU energy").as_deref(),
        Some("1.52 kWh (average 215 W)"),
        "{text}"
    );
    let lowercase = text.to_ascii_lowercase();
    assert!(!lowercase.contains("coverage"), "{text}");
    assert!(!lowercase.contains("uncovered"), "{text}");
    assert!(!lowercase.contains("observed_gpu_intervals"), "{text}");
    assert!(!lowercase.contains("exact"), "{text}");

    // Fractional seconds are rounded to whole seconds; without a ratio the
    // line states the two durations alone.
    let without_ratio = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "coverage_ratio": null,
            "allocation_evidence": "complete"
        }))),
        None,
        None,
    );
    assert_eq!(
        kv_value(
            &stats_text(&without_ratio, &StyleContext::plain()),
            "telemetry uptime"
        )
        .as_deref(),
        Some("53m 18s observed, 1m 53s not observed; complete")
    );

    // The machine-readable forms keep the recorded numbers.
    let json = serde_json::to_value(&complete).expect("json");
    assert_eq!(json["summary"]["observed_seconds"], 3310.0);
    assert_eq!(json["summary"]["uncovered_seconds"], 0.0);
    assert_eq!(json["summary"]["coverage_ratio"], 1.0);
    assert_eq!(json["summary"]["idle_gpu_seconds"], 8975.0);
    assert_eq!(json["summary"]["gpu_energy_joules"], 5_483_713.75);
}

#[test]
fn stats_summary_states_the_allocation_wide_totals_by_their_evidence_class() {
    let text_for = |fields: serde_json::Value, sampler: Option<SamplerSnapshot>, unicode: bool| {
        stats_text(
            &stats_snapshot_of(Some(run_summary_with(fields)), None, sampler),
            &StyleContext::for_test(false, unicode),
        )
    };
    let idle_and_energy = |text: &str| {
        (
            kv_value(text, "GPU idle").expect("GPU idle line"),
            kv_value(text, "GPU energy").expect("GPU energy line"),
        )
    };

    // A lower bound carries the sign and the words, and names the telemetry
    // uptime the bound comes from.
    let lower_bound = text_for(
        serde_json::json!({"allocation_evidence": "lower_bound"}),
        None,
        true,
    );
    assert_eq!(
        idle_and_energy(&lower_bound),
        (
            "≥ 2.5 GPU-h (lower bound, telemetry uptime 97.0%; GPU busy <= 5%)".to_string(),
            "≥ 1.52 kWh (lower bound, telemetry uptime 97.0%; average 215 W)".to_string()
        ),
        "{lower_bound}"
    );
    // A terminal without Unicode gets the ASCII form of the sign.
    let ascii = text_for(
        serde_json::json!({"allocation_evidence": "lower_bound"}),
        None,
        false,
    );
    assert!(
        idle_and_energy(&ascii)
            .0
            .starts_with(">= 2.5 GPU-h (lower bound, "),
        "{ascii}"
    );
    assert!(!ascii.contains('≥'), "{ascii}");
    // Without a recorded ratio the bound still says why it is one.
    let no_ratio = text_for(
        serde_json::json!({"allocation_evidence": "lower_bound", "coverage_ratio": null}),
        None,
        true,
    );
    assert_eq!(
        idle_and_energy(&no_ratio).1,
        "≥ 1.52 kWh (lower bound, gaps excluded; average 215 W)",
        "{no_ratio}"
    );

    // An allocation that was never observed as a whole gets no total, only
    // what the observed GPUs showed.
    let partial = text_for(
        serde_json::json!({"allocation_evidence": "partial_node_scope"}),
        None,
        true,
    );
    assert_eq!(
        idle_and_energy(&partial),
        (
            "not stated (allocation only partly observed; the observed GPUs were idle for 2.5 GPU-h; GPU busy <= 5%)"
                .to_string(),
            "not stated (allocation only partly observed; the observed GPUs used 1.52 kWh; average 215 W)"
                .to_string()
        ),
        "{partial}"
    );

    // A summary without a class (no per-tick coverage events) keeps the
    // older reading: gaps make both totals lower bounds ...
    let gaps_without_class = text_for(serde_json::json!({}), None, true);
    let (idle, energy) = idle_and_energy(&gaps_without_class);
    assert!(idle.starts_with("≥ 2.5 GPU-h (lower bound, "), "{idle}");
    assert!(energy.starts_with("≥ 1.52 kWh (lower bound, "), "{energy}");
    // ... a run without gaps states them as they are ...
    let complete_without_class = text_for(
        serde_json::json!({"coverage_ratio": 1.0, "uncovered_seconds": 0.0}),
        Some(sampler_with_gpu_collector(
            CollectorCoverageScope::Allocation,
            2,
            2,
        )),
        true,
    );
    assert_eq!(
        idle_and_energy(&complete_without_class),
        (
            "2.5 GPU-h (GPU busy <= 5%)".to_string(),
            "1.52 kWh (average 215 W)".to_string()
        ),
        "{complete_without_class}"
    );
    // ... and a GPU collector that sampled the batch node only supports a
    // lower bound for the energy and no idle total.
    let batch_node_without_class = text_for(
        serde_json::json!({"coverage_ratio": 1.0, "uncovered_seconds": 0.0}),
        Some(sampler_with_gpu_collector(
            CollectorCoverageScope::BatchNode,
            2,
            1,
        )),
        true,
    );
    let (idle, energy) = idle_and_energy(&batch_node_without_class);
    assert!(
        idle.starts_with("not stated (allocation only partly observed; "),
        "{idle}"
    );
    assert!(
        energy.starts_with("≥ 1.52 kWh (lower bound, telemetry uptime 100.0%; "),
        "{energy}"
    );
}

#[test]
fn stats_text_and_the_report_take_the_evidence_class_from_one_rule() {
    use hpc_compose::job::{AllocationEvidence, allocation_totals_evidence};

    let classes = [
        None,
        Some(AllocationEvidence::Complete),
        Some(AllocationEvidence::LowerBound),
        Some(AllocationEvidence::PartialNodeScope),
    ];
    for class in classes {
        for ratio in [None, Some(0.5), Some(0.998), Some(0.999), Some(1.0)] {
            for gpu_covers_allocation in [true, false] {
                let mut summary = run_summary_with(serde_json::json!({}));
                summary.allocation_evidence = class;
                summary.coverage_ratio = ratio;
                summary.uncovered_seconds = if ratio.is_some_and(|r| r < 0.999) {
                    112.5
                } else {
                    0.0
                };
                let shared = allocation_totals_evidence(Some(&summary), gpu_covers_allocation);
                let report =
                    crate::report::series::totals_evidence(Some(&summary), gpu_covers_allocation);
                assert_eq!(
                    shared,
                    (report.gpu_energy, report.idle_gpu),
                    "class {class:?}, ratio {ratio:?}, GPU collector covers the allocation: {gpu_covers_allocation}"
                );
                // The class the summary names wins; without one, gaps or a
                // collector that missed part of the allocation lower it.
                let expected = match class {
                    Some(class) => (class, class),
                    None if !gpu_covers_allocation => (
                        AllocationEvidence::LowerBound,
                        AllocationEvidence::PartialNodeScope,
                    ),
                    None if ratio.is_some_and(|ratio| ratio < 0.999) => (
                        AllocationEvidence::LowerBound,
                        AllocationEvidence::LowerBound,
                    ),
                    None => (AllocationEvidence::Complete, AllocationEvidence::Complete),
                };
                assert_eq!(shared, expected, "class {class:?}, ratio {ratio:?}");
            }
        }
    }
}

#[test]
fn stats_phase_table_prints_durations_gpu_time_and_telemetry_uptime() {
    let phase = |name: &str, fields: serde_json::Value| {
        let mut row = serde_json::json!({
            "name": name,
            "track": "main",
            "kind": "declared",
            "iteration_count": 1,
            "active": false,
            "overrun": false,
            "too_short": false,
            "duration_seconds": 0.0,
            "observed_seconds": 0.0,
            "uncovered_seconds": 0.0,
            "degraded_coverage": false,
            "unobserved": false,
            "sub_interval": false
        });
        for (key, value) in fields.as_object().expect("fields object") {
            row[key.as_str()] = value.clone();
        }
        row
    };
    let report_with = |sampler_interval_seconds: u64, residual_wh: f64| {
        let report = serde_json::json!({
            "source": "declared",
            "sampler_interval_seconds": sampler_interval_seconds,
            "phases": [
                phase("queue", serde_json::json!({
                    "duration_seconds": 44.0,
                    "uncovered_seconds": 44.0,
                    "coverage_ratio": 0.0,
                    "degraded_coverage": true,
                    "unobserved": true
                })),
                phase("stage_weights", serde_json::json!({
                    "overrun": true,
                    "duration_seconds": 1009.0,
                    "observed_seconds": 1009.0,
                    "coverage_ratio": 1.0,
                    "gpu_util_pct": {"min": 0.0, "mean": 0.59, "p95": 1.0, "max": 1.0, "sample_count": 1624},
                    "declared_idle_gpu_seconds": 8072.0,
                    "undeclared_idle_gpu_seconds": 0.0,
                    "gpu_energy_wh": 132.3374
                })),
                phase("train", serde_json::json!({
                    "duration_seconds": 2280.0,
                    "observed_seconds": 2167.5,
                    "uncovered_seconds": 112.5,
                    "coverage_ratio": 0.95,
                    "degraded_coverage": true,
                    "gpu_util_pct": {"min": 0.0, "mean": 74.3, "p95": 91.0, "max": 95.0, "sample_count": 3000},
                    "declared_idle_gpu_seconds": 0.0,
                    "undeclared_idle_gpu_seconds": 743.0,
                    "gpu_energy_wh": 1388.0499
                })),
                phase("checkpoint", serde_json::json!({
                    "duration_seconds": 3.0,
                    "observed_seconds": 3.0,
                    "coverage_ratio": 1.0,
                    "sub_interval": true
                }))
            ],
            "conservation": {
                "main_track_duration_seconds": 3289.0,
                "unattributed_duration_seconds": 65.0,
                "gpu_energy_wh_total": 1523.2538,
                "partial_coverage_residual_gpu_energy_wh": residual_wh,
                "conserved_within_tolerance": true
            }
        });
        serde_json::from_value::<hpc_compose::job::PhaseTelemetryReport>(report)
            .expect("phase report")
    };

    let text = stats_text(
        &stats_snapshot_of(None, Some(report_with(5, 0.0)), None),
        &StyleContext::plain(),
    );
    let lines = normalized_lines(&text);
    for expected in [
        "Phases (declared; sampled every 5s):",
        "PHASE TRACK DUR TELEMETRY UPTIME GPU MEAN IDLE (PLANNED/UNPLANNED) ENERGY WH FLAGS",
        "queue main 44s unobserved - - - —",
        "stage_weights main 16m 49s 100% 0.6% 2.2 GPU-h / 0 GPU-s 132.34 overrun",
        "train main 38m 95% 74.3% 0 GPU-s / 12 GPU-min 1388.05 partly measured",
        "checkpoint main 3s 100% - - — (<5s) too short to measure",
        "phases add up to the run total (1.52 kWh); 1m 05s unattributed",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{text}"
        );
    }
    let lowercase = text.to_ascii_lowercase();
    assert!(!lowercase.contains("coverage"), "{text}");
    assert!(!lowercase.contains("partial_cov"), "{text}");

    // A sampler interval of a minute or more reads as a duration too, and a
    // residual left by partly observed phases is named in plain language.
    let slow_sampler = stats_text(
        &stats_snapshot_of(None, Some(report_with(90, 0.5)), None),
        &StyleContext::plain(),
    );
    let lines = normalized_lines(&slow_sampler);
    for expected in [
        "Phases (declared; sampled every 1m 30s):",
        "checkpoint main 3s 100% - - — (<1m 30s) too short to measure",
        "phases add up to the run total (1.52 kWh); 0.50 Wh residual from partly measured phases; 1m 05s unattributed",
    ] {
        assert!(
            lines.iter().any(|line| line == expected),
            "{expected}:\n{slow_sampler}"
        );
    }

    // Keep percentages on the same side of the inclusion threshold while
    // retaining enough digits to recover each raw ratio in CSV.
    let mut fractional = report_with(5, 0.0);
    fractional.phases[1].coverage_ratio = Some(0.998);
    fractional.phases[2].coverage_ratio = Some(0.946);
    let fractional = stats_snapshot_of(None, Some(fractional), None);
    let phase_text = stats_text(&fractional, &StyleContext::plain());
    assert!(
        phase_text.contains("99.8%") && phase_text.contains("94.6%"),
        "{phase_text}"
    );
    let mut precise_csv = Vec::new();
    write_stats_snapshot_csv(&mut precise_csv, &fractional).unwrap();
    let precise_csv = String::from_utf8(precise_csv).unwrap();
    assert!(
        precise_csv.contains("\"0.998\"") && precise_csv.contains("\"0.946\""),
        "{precise_csv}"
    );

    // The CSV form keeps the seconds and its header.
    let mut csv_out = Vec::new();
    write_stats_snapshot_csv(
        &mut csv_out,
        &stats_snapshot_of(None, Some(report_with(5, 0.0)), None),
    )
    .expect("csv");
    let csv = String::from_utf8(csv_out).expect("utf8");
    assert!(
        csv.starts_with(
            "job_id,phase,track,kind,iterations,duration_seconds,observed_seconds,uncovered_seconds,coverage_ratio,"
        ),
        "{csv}"
    );
    assert!(
        csv.lines().any(|line| line
            == "\"12345\",\"train\",\"main\",\"declared\",1,2280.00,2167.50,112.50,\"0.95\",\"74.30\",\"91.00\",\"\",\"\",\"\",\"0.00\",\"743.00\",\"1388.0499\",\"\",false,false,false"),
        "{csv}"
    );
}

#[test]
fn writer_helpers_cover_status_stats_artifacts_and_verbose_inspect() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let runtime_image = tmpdir.path().join("prepared.sqsh");
    fs::write(&runtime_image, "x").expect("runtime");
    let mut service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        runtime_image,
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    service.environment = vec![("TOKEN".into(), "secret".into())];
    service.volumes = vec!["./app:/workspace".into()];
    service.working_dir = Some("/workspace".into());
    service.readiness = Some(ReadinessSpec::Http {
        url: "http://127.0.0.1:8000/health".into(),
        status_code: 200,
        timeout: Some(crate::spec::SpecDuration(30)),
    });
    service.depends_on = vec![ServiceDependency {
        name: "db".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service.clone()],
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let mut status = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "COMPLETED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: Some("finished".into()),
        },
        queue_diagnostics: Some(QueueDiagnostics {
            pending_reason: None,
            eligible_time: Some("2026-04-06T10:00:00".into()),
            start_time: Some("2026-04-06T10:05:00".into()),
        }),
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: true,
            updated_at: Some(1),
            updated_age_seconds: Some(70),
        },
        services: vec![ServiceLogStatus {
            failure_policy_mode: Some("restart_on_failure".into()),
            restart_count: Some(1),
            max_restarts: Some(3),
            window_seconds: Some(60),
            max_restarts_in_window: Some(3),
            restart_failures_in_window: Some(1),
            last_exit_code: Some(0),
            assertions: Some(ServiceAssertionStatus {
                configured: true,
                status: Some("failed".into()),
                expected_exit_code: Some(0),
                artifacts_contain: Some("/hpc-compose/job/model/*.pt".into()),
                max_duration_seconds: Some(7200),
                duration_seconds: Some(7210),
                failures: vec!["expected max_duration_seconds <= 7200, got 7210".into()],
            }),
            placement_mode: Some("distributed".into()),
            nodes: Some(2),
            ntasks: Some(4),
            ntasks_per_node: Some(2),
            nodelist: Some("node01 node02".into()),
            step_name: Some("hpc-compose:svc_name".into()),
            launcher_pid: Some(4242),
            healthy: Some(true),
            completed_successfully: Some(false),
            readiness_configured: Some(true),
            status: Some("ready".into()),
            ..sample_service_status(tmpdir.path().join(".hpc-compose/12345/logs/svc.log"))
        }],
        telemetry_coverage: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::BatchNode,
                expected_nodes: 4,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: None,
                degraded_ticks: Some(1),
                reason: Some("fanout failed".into()),
            },
        }],
        watchdog: None,
        attempt: Some(1),
        is_resume: Some(true),
        resume_dir: Some(PathBuf::from("/shared/runs/demo")),
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut status_out = Vec::new();
    write_status_snapshot(&mut status_out, &StyleContext::plain(), &status, None).expect("status");
    let status_text = String::from_utf8(status_out).expect("utf8");
    let status_plain = strip_ansi(&status_text);
    assert_eq!(status_plain, status_text, "plain style must not emit ANSI");
    assert!(
        status_plain.starts_with("Job 12345  + COMPLETED  (sacct)  attempt 1\n"),
        "{status_plain}"
    );
    assert!(status_plain.contains("\nScheduler:\n"));
    assert_eq!(kv_value(&status_plain, "note").as_deref(), Some("finished"));
    assert_eq!(
        kv_value(&status_plain, "eligible time").as_deref(),
        Some("2026-04-06T10:00:00")
    );
    assert_eq!(
        kv_value(&status_plain, "start time").as_deref(),
        Some("2026-04-06T10:05:00")
    );
    let warning = "! TELEMETRY DEGRADED: GPU covers batch node only (1/4)";
    assert!(status_plain.contains(warning));
    assert!(status_plain.find(warning) < status_plain.find("\nServices:\n"));
    // Finished jobs keep the borderless services table.
    let status_lines = normalized_lines(&status_plain);
    assert!(
        status_lines
            .iter()
            .any(|line| line == "SERVICE STATUS READY EXIT RESTARTS DURATION"),
        "{status_plain}"
    );
    assert!(
        status_lines
            .iter()
            .any(|line| line == "svc/name ready passed 0 1/3 -"),
        "{status_plain}"
    );
    assert_eq!(
        kv_value(&status_plain, "failure policy").as_deref(),
        Some("restart_on_failure, 1/3 failures in 60s window")
    );
    assert_eq!(
        kv_value(&status_plain, "assertions").as_deref(),
        Some(
            "failed  exit_code=0 artifacts_contain=/hpc-compose/job/model/*.pt duration=7210/7200s"
        )
    );
    assert!(
        status_lines
            .iter()
            .any(|line| line == "x expected max_duration_seconds <= 7200, got 7210"),
        "{status_plain}"
    );
    assert_eq!(
        kv_value(&status_plain, "placement").as_deref(),
        Some("distributed nodes=2 ntasks=4 ntasks_per_node=2 nodelist=node01 node02")
    );
    assert!(status_plain.contains("\nRuntime:\n"));
    assert!(status_plain.find("\nServices:\n") < status_plain.find("\nRuntime:\n"));
    assert_eq!(kv_value(&status_plain, "resumed").as_deref(), Some("yes"));
    assert_eq!(
        kv_value(&status_plain, "resume dir").as_deref(),
        Some("/shared/runs/demo")
    );
    assert!(status_plain.contains("\nLogs:\n"));
    assert!(
        status_lines
            .iter()
            .any(|line| line.starts_with("svc/name ") && line.ends_with("svc.log not found")),
        "{status_plain}"
    );
    assert!(
        status_lines
            .iter()
            .any(|line| line.starts_with("batch ")
                && line.ends_with("slurm-12345.out updated 1m ago")),
        "{status_plain}"
    );

    status.verification = Some(StatusVerificationReport {
        schema_version: 1,
        ok: false,
        errors: 1,
        warnings: 0,
        checks: vec![StatusVerificationCheck {
            id: "scheduler-vs-runtime".to_string(),
            severity: "error".to_string(),
            status: "failed".to_string(),
            summary: "scheduler is terminal but runtime still appears active".to_string(),
            detail: Some("service 'svc/name' status is running".to_string()),
            suggestion: Some("Inspect the latest state.json and service logs".to_string()),
        }],
    });
    let mut verify_out = Vec::new();
    write_status_snapshot(&mut verify_out, &StyleContext::plain(), &status, None)
        .expect("status with verification");
    let verify_plain = strip_ansi(&String::from_utf8(verify_out).expect("utf8"));
    assert!(verify_plain.contains("\nVerification:\n"));
    assert_eq!(
        kv_value(&verify_plain, "state").as_deref(),
        Some("drift detected (errors: 1, warnings: 0)")
    );
    assert!(
        verify_plain
            .contains("[error:failed] scheduler is terminal but runtime still appears active")
    );
    assert!(verify_plain.contains("detail: service 'svc/name' status is running"));
    assert!(verify_plain.contains("next: Inspect the latest state.json and service logs"));
    assert!(verify_plain.find("\nVerification:\n") < verify_plain.find("\nServices:\n"));

    let waiting = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "WAITING_FOR_ACCOUNTING".into(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some(
                "job just disappeared from squeue and has not appeared in sacct yet".into(),
            ),
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: Vec::new(),
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut waiting_out = Vec::new();
    write_status_snapshot(&mut waiting_out, &StyleContext::plain(), &waiting, None)
        .expect("waiting");
    let waiting_text = String::from_utf8(waiting_out).expect("utf8");
    let waiting_plain = strip_ansi(&waiting_text);
    // Pseudo states carry no glyph or color but still lead the verdict line.
    assert!(
        waiting_plain.starts_with("Job 12345  WAITING_FOR_ACCOUNTING  (local-only)\n"),
        "{waiting_plain}"
    );
    assert_eq!(
        kv_value(&waiting_plain, "note").as_deref(),
        Some("job just disappeared from squeue and has not appeared in sacct yet")
    );
    assert!(waiting_plain.contains("\nServices:\n  no service state recorded yet\n"));
    assert!(!waiting_plain.contains("pending reason:"));
    assert!(!waiting_plain.contains("eligible time:"));
    assert!(!waiting_plain.contains("start time:"));

    let stats = StatsSnapshot {
        job_id: "12345".into(),
        record: Some(record.clone()),
        metrics_dir: Some(tmpdir.path().join(".hpc-compose/12345/metrics")),
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: Some("visible".into()),
        },
        available: true,
        reason: Some("ignored once available".into()),
        source: "sampler+sstat".into(),
        notes: vec!["note one".into()],
        sampler: Some(SamplerSnapshot {
            interval_seconds: 5,
            collectors: vec![
                CollectorStatus {
                    name: "gpu".into(),
                    enabled: true,
                    available: true,
                    note: None,
                    last_sampled_at: Some("2026-04-05T10:00:10Z".into()),
                    coverage: Some(CollectorCoverage {
                        scope: CollectorCoverageScope::BatchNode,
                        expected_nodes: 4,
                        observed_nodes: 1,
                        degraded: true,
                        currently_degraded: None,
                        degraded_ticks: Some(1),
                        reason: Some("fanout failed".into()),
                    }),
                },
                CollectorStatus {
                    name: "slurm".into(),
                    enabled: false,
                    available: false,
                    note: None,
                    last_sampled_at: None,
                    coverage: None,
                },
            ],
            gpu: Some(GpuSnapshot {
                sampled_at: "2026-04-05T10:00:10Z".into(),
                nodes: vec![hpc_compose::job::GpuNodeSummary {
                    node: Some("node01".into()),
                    gpu_count: 1,
                    avg_utilization_gpu: Some(87.0),
                    memory_used_mib: Some(4096),
                    memory_total_mib: Some(8192),
                    power_draw_w: Some(220.0),
                    power_limit_w: Some(300.0),
                }],
                gpus: vec![GpuDeviceSample {
                    node: Some("node01".into()),
                    rank: None,
                    local_rank: None,
                    service: None,
                    collector: Some("nvidia-smi".into()),
                    vendor: None,
                    device_kind: None,
                    parent_uuid: None,
                    mig_gi_id: None,
                    mig_ci_id: None,
                    mig_profile: None,
                    index: Some("0".into()),
                    uuid: Some("GPU-0".into()),
                    name: Some("A100".into()),
                    utilization_gpu: Some("87".into()),
                    utilization_memory: Some("73".into()),
                    memory_used_mib: Some("4096".into()),
                    memory_total_mib: Some("8192".into()),
                    temperature_c: Some("55".into()),
                    power_draw_w: Some("220".into()),
                    power_limit_w: Some("300".into()),
                }],
                processes: vec![GpuProcessSample {
                    node: Some("node01".into()),
                    rank: None,
                    local_rank: None,
                    service: None,
                    collector: Some("nvidia-smi".into()),
                    gpu_uuid: Some("GPU-0".into()),
                    pid: Some("4242".into()),
                    process_name: Some("python".into()),
                    used_memory_mib: Some("2048".into()),
                }],
            }),
            slurm: None,
            cpu: None,
        }),
        steps: vec![sample_step()],
        accounting: None,
        first_failure: Some(hpc_compose::job::FirstFailure {
            service: "trainer".into(),
            exit_code: 42,
            at_unix: Some(1_774_000_000),
            node: Some("node01".into()),
            rank: None,
        }),
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        attempt: Some(1),
        is_resume: Some(true),
        resume_dir: Some(PathBuf::from("/shared/runs/demo")),
    };
    let mut stats_out = Vec::new();
    write_stats_snapshot(&mut stats_out, &StyleContext::plain(), &stats).expect("stats");
    let stats_text = String::from_utf8(stats_out).expect("utf8");
    let stats_lines = normalized_lines(&stats_text);
    let has_line =
        |predicate: &dyn Fn(&str) -> bool| stats_lines.iter().any(|line| predicate(line));
    assert!(
        stats_text.starts_with("Job 12345  * RUNNING  (squeue)  attempt 1\n"),
        "{stats_text}"
    );
    assert_eq!(
        kv_value(&stats_text, "stats source").as_deref(),
        Some("sampler+sstat")
    );
    assert_eq!(kv_value(&stats_text, "resumed").as_deref(), Some("yes"));
    assert_eq!(
        kv_value(&stats_text, "resume dir").as_deref(),
        Some("/shared/runs/demo")
    );
    assert!(
        has_line(&|line| line.starts_with("gpu available 2026-04-05T10:00:10Z")),
        "{stats_text}"
    );
    assert!(
        !has_line(&|line| line.starts_with("slurm ")),
        "{stats_text}"
    );
    assert!(stats_text.contains(warning));
    assert!(stats_text.find(warning) < stats_text.find("GPU snapshot"));
    assert!(has_line(&|line| line == "GPU snapshot 2026-04-05T10:00:10Z"));
    assert!(
        has_line(&|line| line == "node01 1 87.0% 4096 / 8192 MiB"),
        "{stats_text}"
    );
    assert_eq!(kv_value(&stats_text, "service").as_deref(), Some("trainer"));
    assert!(
        has_line(&|line| line.starts_with("4242 python") && line.ends_with("2048 MiB")),
        "{stats_text}"
    );
    assert!(
        has_line(&|line| line.starts_with("STEP NTASKS AVG CPU/TASK AVE RSS MAX RSS GPUS GPU UTIL")),
        "{stats_text}"
    );
    assert!(
        has_line(&|line| line.starts_with("12345.0 1 3s 128.0 MiB 256.0 MiB 1 87 4096M")),
        "{stats_text}"
    );
    assert!(
        !stats_text.contains("TRES USAGE"),
        "raw TRES usage column must be omitted from human text output:\n{stats_text}"
    );
    assert!(
        stats_text.contains("MEM BANDWIDTH %"),
        "GPU device table should label memory bandwidth clearly:\n{stats_text}"
    );
    // Available stats keep the reason as plain context rather than a warning.
    assert_eq!(
        kv_value(&stats_text, "stats reason").as_deref(),
        Some("ignored once available")
    );

    let mut csv_out = Vec::new();
    write_stats_snapshot_csv(&mut csv_out, &stats).expect("csv");
    let csv_text = String::from_utf8(csv_out).expect("utf8");
    assert!(csv_text.contains("job_id,scheduler_state,scheduler_source,stats_source"));
    assert!(csv_text.contains("\"12345\",\"RUNNING\",\"squeue\",\"sampler+sstat\""));
    assert!(csv_text.contains("\"12345.0\""));

    let mut jsonl_out = Vec::new();
    write_stats_snapshot_jsonl(&mut jsonl_out, &stats).expect("jsonl");
    let jsonl_text = String::from_utf8(jsonl_out).expect("utf8");
    assert!(jsonl_text.contains("\"record_type\":\"summary\""));
    assert!(jsonl_text.contains("\"record_type\":\"collector\""));
    assert!(jsonl_text.contains("\"record_type\":\"gpu_device\""));
    assert!(jsonl_text.contains("\"record_type\":\"gpu_process\""));
    assert!(jsonl_text.contains("\"record_type\":\"step\""));
    assert!(jsonl_text.contains("\"attempt\":1"));
    assert!(jsonl_text.contains("\"is_resume\":true"));
    let collector_row = jsonl_text
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|row| row["record_type"] == "collector" && row["name"] == "gpu")
        .expect("GPU collector JSONL row");
    assert_eq!(collector_row["coverage"]["scope"], "batch_node");
    assert_eq!(collector_row["coverage"]["observed_nodes"], 1);

    let unavailable_stats = StatsSnapshot {
        available: false,
        sampler: None,
        steps: Vec::new(),
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        source: "sstat".into(),
        notes: Vec::new(),
        reason: Some("job is pending".into()),
        metrics_dir: None,
        record: None,
        job_id: "12345".into(),
        scheduler: SchedulerStatus {
            state: "PENDING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        attempt: None,
        is_resume: None,
        resume_dir: None,
    };
    let mut unavailable_out = Vec::new();
    write_stats_snapshot(
        &mut unavailable_out,
        &StyleContext::plain(),
        &unavailable_stats,
    )
    .expect("stats");
    let unavailable_text = String::from_utf8(unavailable_out).expect("utf8");
    assert!(unavailable_text.starts_with("Job 12345  o PENDING  (squeue)\n"));
    assert_eq!(
        kv_value(&unavailable_text, "stats reason").as_deref(),
        Some("job is pending")
    );
    assert!(!unavailable_text.contains("\nSteps:\n"));
    assert!(!unavailable_text.contains("\nTelemetry:\n"));

    let mut unavailable_csv = Vec::new();
    write_stats_snapshot_csv(&mut unavailable_csv, &unavailable_stats).expect("csv");
    assert_eq!(
        String::from_utf8(unavailable_csv).expect("utf8"),
        "job_id,scheduler_state,scheduler_source,stats_source,step_id,ntasks,ave_cpu,ave_rss,max_rss,alloc_tres,tres_usage_in_ave,gpu_count,gpu_util,gpu_mem,alloc_tres_map,usage_tres_in_ave_map\n"
    );

    let report = ArtifactExportReport {
        record: record.clone(),
        manifest_path: tmpdir.path().join("manifest.json"),
        payload_dir: tmpdir.path().join("payload"),
        export_dir: tmpdir.path().join("results"),
        manifest: ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: Some(1),
            is_resume: Some(true),
            resume_dir: Some(PathBuf::from("/shared/runs/demo")),
            declared_source_patterns: vec!["/x/**".into()],
            matched_source_paths: vec!["/x/a".into()],
            copied_relative_paths: vec!["a".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::from([(
                "default".into(),
                hpc_compose::job::ArtifactBundleManifest {
                    declared_source_patterns: vec!["/x/**".into()],
                    matched_source_paths: vec!["/x/a".into()],
                    copied_relative_paths: vec!["a".into()],
                    warnings: Vec::new(),
                },
            )]),
            file_digests: BTreeMap::new(),
        },
        selected_bundles: vec!["default".into()],
        bundles: Vec::new(),
        exported_paths: vec![tmpdir.path().join("results/a")],
        tarball_paths: Vec::new(),
        warnings: vec!["missing optional path".into()],
    };
    let mut report_out = Vec::new();
    write_artifact_export_report(&mut report_out, &report).expect("artifacts");
    let report_text = String::from_utf8(report_out).expect("utf8");
    let report_plain = strip_ansi(&report_text);
    assert!(report_plain.contains("collect policy: always"));
    assert!(report_plain.contains("attempt: 1"));
    assert!(report_plain.contains("is resume: yes"));
    assert!(report_plain.contains("resume dir: /shared/runs/demo"));
    assert!(report_plain.contains("warning: missing optional path"));
    assert!(report_plain.contains("exported: "));

    let plan_model = hpc_compose::planner::Plan {
        spec_path: tmpdir.path().join("compose.yaml"),
        project_dir: tmpdir.path().to_path_buf(),
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: hpc_compose::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![hpc_compose::planner::PlannedService {
            read_only: false,
            name: service.name.clone(),
            image: service.source.clone(),
            execution: service.execution.clone(),
            environment: service.environment.clone(),
            volumes: service.volumes.clone(),
            working_dir: service.working_dir.clone(),
            wrap: None,
            depends_on: service.depends_on.clone(),
            readiness: service.readiness.clone(),
            assertions: service.assertions.clone(),
            failure_policy: service.failure_policy.clone(),
            placement: service.placement.clone(),
            slurm: service.slurm.clone(),
            prepare: service.prepare.clone(),
        }],
    };
    let mut inspect_out = Vec::new();
    write_plan_inspect_verbose(
        &mut inspect_out,
        &StyleContext::plain(),
        &plan_model,
        &PlanInspection::new(&plan, &BTreeSet::new()),
        None,
    )
    .expect("inspect");
    let inspect_text = String::from_utf8(inspect_out).expect("utf8");
    assert!(inspect_text.starts_with("Plan: demo\n"), "{inspect_text}");
    assert!(inspect_text.contains("\nServices:\n"));
    assert!(
        inspect_text.contains("\nService svc/name\n"),
        "{inspect_text}"
    );
    for (key, value) in [
        ("execution form", "shell"),
        ("depends_on", "db(service_healthy)"),
        (
            "readiness",
            "http http://127.0.0.1:8000/health (status 200 timeout 30s)",
        ),
        ("rebuild reason", "prepare.mounts are present"),
        (
            "reuse policy",
            "rebuild on prepare because prepare.mounts are present",
        ),
        ("base cache state", "cache miss"),
    ] {
        assert_eq!(
            kv_value(&inspect_text, key).as_deref(),
            Some(value),
            "{key}:\n{inspect_text}"
        );
    }
    // Multi-line blocks stay indented under their service.
    assert!(inspect_text.contains("\n  mounts:\n    - "));
    assert!(inspect_text.contains("\n    - ./app:/workspace\n  environment:\n    - TOKEN\n"));
    assert!(inspect_text.contains("  effective srun args:\n    srun \\\n"));
}

#[test]
fn service_step_geometry_preserves_exact_placement_mode_labels() {
    let mut service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        PathBuf::from("/shared/cache/redis.sqsh"),
        None,
    );

    let cases = [
        (ServicePlacementMode::PrimaryNode, "primary_node"),
        (ServicePlacementMode::Partitioned, "partitioned"),
        (ServicePlacementMode::Distributed, "distributed"),
    ];
    for (mode, label) in cases {
        service.placement.mode = mode;
        assert_eq!(
            format_service_step_geometry(&service),
            format!("mode={label} nodes=1 ntasks=1 ntasks_per_node=auto")
        );
    }
}

#[test]
fn helper_functions_cover_remaining_formatting_paths() {
    assert_eq!(
        execution_form_label(&ExecutionSpec::ImageDefault),
        "image-default"
    );
    assert_eq!(
        execution_form_label(&ExecutionSpec::Shell("echo".into())),
        "shell"
    );
    assert_eq!(
        execution_form_label(&ExecutionSpec::Exec(vec!["echo".into()])),
        "exec"
    );
    assert_eq!(readiness_description(None), "none");
    assert_eq!(
        readiness_description(Some(&ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(5)
        })),
        "sleep 5s"
    );
    assert_eq!(
        readiness_description(Some(&ReadinessSpec::Tcp {
            host: None,
            port: 5432,
            timeout: None,
        })),
        "tcp 127.0.0.1:5432 (timeout 60s)"
    );
    assert_eq!(
        readiness_description(Some(&ReadinessSpec::Log {
            pattern: "ready".into(),
            timeout: Some(crate::spec::SpecDuration(9)),
        })),
        "log 'ready' (timeout 9s)"
    );
    assert_eq!(format_age_seconds(59), "59s ago");
    assert_eq!(format_age_seconds(61), "1m ago");
    assert_eq!(format_age_seconds(7_200), "2h ago");
    assert_eq!(format_age_seconds(172_800), "2d ago");
    assert_eq!(
        format_dependencies(&[
            ServiceDependency {
                name: "db".into(),
                condition: DependencyCondition::ServiceStarted,
                implicit: false,
            },
            ServiceDependency {
                name: "cache".into(),
                condition: DependencyCondition::ServiceHealthy,
                implicit: false,
            },
        ]),
        "db(service_started),cache(service_healthy)"
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let runtime_image = tmpdir.path().join("runtime.sqsh");
    let service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        runtime_image.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    assert_eq!(
        cache_rebuild_reason(&service, reuse_expectation(&service, RuntimeBackend::Pyxis))
            .map(|reason| reason.label()),
        Some("runtime cache artifact is missing or uncommitted")
    );
    fs::write(&runtime_image, "x").expect("runtime");
    commit_prepared_image(&service);
    assert_eq!(
        cache_rebuild_reason(&service, reuse_expectation(&service, RuntimeBackend::Pyxis)),
        None
    );

    let unprepared = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("unprepared-missing.sqsh"),
        None,
    );
    assert_eq!(
        cache_rebuild_reason(
            &unprepared,
            reuse_expectation(&unprepared, RuntimeBackend::Pyxis)
        ),
        None
    );

    let forced = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("forced-missing.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    assert_eq!(
        cache_rebuild_reason(&forced, reuse_expectation(&forced, RuntimeBackend::Pyxis))
            .map(|reason| reason.label()),
        Some("prepare.mounts are present")
    );
}

#[test]
fn cancel_job_covers_remaining_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let empty_fail = tmpdir.path().join("scancel-empty");
    write_script(&empty_fail, "#!/bin/bash\nset -euo pipefail\nexit 1\n");
    let err =
        crate::job::cancel_job("42", empty_fail.to_str().expect("path")).expect_err("empty fail");
    assert_eq!(err.to_string(), "scancel failed for job 42");

    let stderr_fail = tmpdir.path().join("scancel-stderr");
    write_script(
        &stderr_fail,
        "#!/bin/bash\nset -euo pipefail\necho boom >&2\nexit 1\n",
    );
    let err =
        crate::job::cancel_job("42", stderr_fail.to_str().expect("path")).expect_err("stderr fail");
    assert!(err.to_string().contains("scancel failed for job 42: boom"));

    let err = crate::job::cancel_job(
        "42",
        tmpdir.path().join("missing-bin").to_str().expect("path"),
    )
    .expect_err("missing binary");
    assert!(err.to_string().contains("failed to execute"));
}

#[test]
fn stdout_entrypoints_cover_public_output_wrappers() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_valid_compose(tmpdir.path(), &cache_dir);
    let plan = crate::commands::load::load_plan_from_path(&compose).expect("plan");
    let runtime = hpc_compose::runtime_plan::build_runtime_plan(&plan);
    let record = submission_record(tmpdir.path(), &runtime, "12345");

    let status = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: Some("visible".into()),
        },
        queue_diagnostics: Some(QueueDiagnostics {
            pending_reason: None,
            eligible_time: Some("2026-04-06T10:00:00".into()),
            start_time: Some("2026-04-06T10:05:00".into()),
        }),
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: Vec::new(),
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: Some(1),
        is_resume: Some(false),
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };

    let stats = StatsSnapshot {
        job_id: "12345".into(),
        record: Some(record.clone()),
        metrics_dir: Some(tmpdir.path().join(".hpc-compose/12345/metrics")),
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        available: true,
        reason: None,
        source: "sstat".into(),
        notes: Vec::new(),
        sampler: None,
        steps: vec![sample_step()],
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        attempt: Some(1),
        is_resume: Some(false),
        resume_dir: None,
    };

    let artifact_report = ArtifactExportReport {
        record: record.clone(),
        manifest_path: tmpdir.path().join("manifest.json"),
        payload_dir: tmpdir.path().join("payload"),
        export_dir: tmpdir.path().join("results"),
        manifest: ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: Some(1),
            is_resume: Some(false),
            resume_dir: None,
            declared_source_patterns: vec!["/x/**".into()],
            matched_source_paths: vec!["/x/a".into()],
            copied_relative_paths: vec!["a".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::new(),
            file_digests: BTreeMap::new(),
        },
        selected_bundles: vec!["default".into()],
        bundles: Vec::new(),
        exported_paths: vec![tmpdir.path().join("results/a")],
        tarball_paths: Vec::new(),
        warnings: Vec::new(),
    };

    let inventory = JobInventoryEntry {
        compose_file: compose.clone(),
        compose_metadata_root: tmpdir.path().join(".hpc-compose"),
        job_id: "12345".into(),
        kind: SubmissionKind::Main,
        is_latest: true,
        submitted_at: 1_775_807_600,
        age_seconds: 42,
        submit_dir: tmpdir.path().to_path_buf(),
        record_path: tmpdir.path().join(".hpc-compose/jobs/12345.json"),
        archived_script_path: None,
        runtime_job_root: tmpdir.path().join(".hpc-compose/12345"),
        runtime_job_root_present: true,
        legacy_runtime_job_root: tmpdir.path().join(".hpc-compose/legacy/12345"),
        legacy_runtime_job_root_present: false,
        runtime_cache_dir: tmpdir.path().join("cache/runtime/12345"),
        runtime_cache_dir_present: false,
        batch_log: tmpdir
            .path()
            .join(".hpc-compose/logs/hpc-compose-12345.out"),
        batch_log_managed: true,
        disk_usage_bytes: Some(2_048),
        lineage: None,
        scheduler_state: None,
        scheduler_terminal: None,
        attention: None,
        freshness: None,
        display_name: None,
        active_phase: None,
        wall_elapsed_seconds: None,
        wall_limit_seconds: None,
        services: Vec::new(),
        telemetry: None,
        failure: None,
    };
    let scan = JobInventoryScan {
        scan_root: tmpdir.path().to_path_buf(),
        jobs: vec![inventory.clone()],
    };
    let cleanup = CleanupReport {
        compose_file: compose,
        mode: "age".into(),
        dry_run: true,
        removed_job_ids: vec!["12345".into()],
        kept_job_ids: vec!["67890".into()],
        latest_pointer_job_id_before: Some("12345".into()),
        latest_job_id_before: Some("12345".into()),
        latest_job_id_after: Some("67890".into()),
        total_bytes_reclaimed: Some(2_048),
        jobs: vec![CleanupJobReport {
            inventory,
            selected: true,
            bytes_reclaimed: Some(2_048),
            removable_paths: vec![tmpdir.path().join(".hpc-compose/jobs/12345.json")],
        }],
        deep: None,
    };

    let mut inventory_text = Vec::new();
    write_job_inventory_scan(
        &mut inventory_text,
        &StyleContext::plain(),
        &InventoryView {
            report: &scan,
            disk_usage: true,
            lineage: false,
            total_jobs: scan.jobs.len(),
        },
    )
    .expect("write inventory text");
    let inventory_text = String::from_utf8(inventory_text).expect("inventory UTF-8");
    let inventory_lines = normalized_lines(&inventory_text);
    assert!(
        inventory_lines
            .iter()
            .any(|line| line.starts_with("JOB NAME STATE AGE WALL DIR") && line.ends_with(" DISK")),
        "{inventory_text}"
    );
    assert!(
        inventory_lines
            .iter()
            .any(|line| line.contains("12345 ") && line.ends_with(" 2.0 KiB latest")),
        "{inventory_text}"
    );

    let mut cleanup_text = Vec::new();
    write_cleanup_report(&mut cleanup_text, &cleanup, true).expect("write cleanup text");
    let cleanup_text = String::from_utf8(cleanup_text).expect("cleanup UTF-8");
    assert!(cleanup_text.contains("total bytes reclaimed: 2.0 KiB\n"));
    assert!(cleanup_text.contains(" size=2.0 KiB\n"));

    assert_eq!(resolve_stats_output_format(None), StatsOutputFormat::Text);
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Csv)),
        StatsOutputFormat::Csv
    );
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Json)),
        StatsOutputFormat::Json
    );

    print_status_snapshot(&status, Some(DiagnosisContext::Live(" -f compose.yaml")))
        .expect("print status snapshot");
    print_stats_snapshot(&stats).expect("print stats snapshot");
    print_artifact_export_report(&artifact_report).expect("print artifact export report");
    print_plan_inspect_verbose_with_profile(
        &plan,
        &PlanInspection::new(&runtime, &BTreeSet::new()),
        None,
    )
    .expect("print verbose inspect");
    print_job_inventory_scan(&scan, true, false).expect("print job inventory");
    print_cleanup_report(&cleanup, true).expect("print cleanup report");
}

#[test]
fn run_command_covers_success_and_error_arms() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_valid_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch_ok = write_fake_sbatch(tmpdir.path(), true);
    let sbatch_fail = write_fake_sbatch(tmpdir.path(), false);
    let empty_cache = tmpdir.path().join("empty-cache");
    fs::create_dir_all(&empty_cache).expect("empty cache");
    let no_id_sbatch = tmpdir.path().join("sbatch-no-id");
    write_script(
        &no_id_sbatch,
        "#!/bin/bash\nset -euo pipefail\necho 'submitted without id'\n",
    );
    let scancel_ok = tmpdir.path().join("scancel-ok");
    write_script(
        &scancel_ok,
        "#!/bin/bash\nset -euo pipefail\necho 'cancel ok'\n",
    );
    let scancel_fail = tmpdir.path().join("scancel-fail");
    write_script(
        &scancel_fail,
        "#!/bin/bash\nset -euo pipefail\necho 'denied' >&2\nexit 1\n",
    );

    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Validate {
            strict_env: false,
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("validate");
    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Render {
            output: None,
            annotate: false,
            wrap: Vec::new(),
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("render stdout");
    let rendered = tmpdir.path().join("rendered.sbatch");
    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Render {
            output: Some(rendered.clone()),
            annotate: false,
            wrap: Vec::new(),
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("render file");
    assert!(rendered.exists());
    let render_err = run_command_with_file(
        Commands::Authoring(AuthoringCommand::Render {
            output: Some(tmpdir.path().join("missing-parent/rendered.sbatch")),
            annotate: false,
            wrap: Vec::new(),
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect_err("render write failure");
    assert!(
        render_err
            .to_string()
            .contains("failed to write rendered script")
    );

    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Prepare {
            enroot_bin: enroot.display().to_string(),
            apptainer_bin: "apptainer".into(),
            singularity_bin: "singularity".into(),
            huggingface_cli_bin: "huggingface-cli".into(),
            keep_failed_prep: false,
            force_rebuild: true,
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("prepare");

    let err = run_command_with_file(
        Commands::Authoring(AuthoringCommand::Preflight {
            strict: true,
            fs_probes: false,
            format: None,
            enroot_bin: enroot.display().to_string(),
            apptainer_bin: "apptainer".into(),
            singularity_bin: "singularity".into(),
            sbatch_bin: sbatch_ok.display().to_string(),
            scancel_bin: "scancel".into(),
            srun_bin: srun.display().to_string(),
            scontrol_bin: "scontrol".into(),
        }),
        Some(compose.clone()),
    )
    .expect_err("strict warnings");
    assert!(err.to_string().contains("preflight reported warnings"));
    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Preflight {
            strict: false,
            fs_probes: false,
            format: None,
            enroot_bin: enroot.display().to_string(),
            apptainer_bin: "apptainer".into(),
            singularity_bin: "singularity".into(),
            sbatch_bin: sbatch_ok.display().to_string(),
            scancel_bin: "scancel".into(),
            srun_bin: srun.display().to_string(),
            scontrol_bin: "scontrol".into(),
        }),
        Some(compose.clone()),
    )
    .expect("non-strict preflight");

    run_command_with_file(
        Commands::Authoring(AuthoringCommand::Inspect {
            tree: false,
            dependencies: false,
            dependencies_format: hpc_compose::cli::DependencyOutputFormat::Text,
            wrap: Vec::new(),
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("inspect");

    let err = run_command_with_file(
        Commands::Submission(SubmissionCommand::Up {
            launch: RuntimeLaunchArgs {
                enroot_bin: enroot.display().to_string(),
                apptainer_bin: "apptainer".into(),
                singularity_bin: "singularity".into(),
                huggingface_cli_bin: "huggingface-cli".into(),
                keep_failed_prep: false,
                skip_prepare: true,
                force_rebuild: false,
                no_preflight: true,
            },
            prepare_verbose: false,
            script_out: None,
            wrap: Vec::new(),
            sbatch_bin: sbatch_fail.display().to_string(),
            srun_bin: srun.display().to_string(),
            squeue_bin: "squeue".into(),
            sacct_bin: "sacct".into(),
            local: false,
            allow_resume_changes: false,
            resume_diff_only: false,
            dry_run: false,
            detach: true,
            watch_queue: false,
            queue_warn_after: None,
            watch_mode: WatchMode::Auto,
            hold_on_exit: HoldOnExit::Failure,
            notify: None,
            no_receipt: false,
            format: None,
            print_endpoints: false,
            metrics_interval: None,
            no_metrics: false,
            parent_job: None,
            relation: crate::cli::LineageRelationArg::Rerun,
            yes: false,
            remote: None,
            remote_install: RemoteInstallMode::Auto,
        }),
        Some(compose.clone()),
    )
    .expect_err("sbatch fail");
    assert!(err.to_string().contains("sbatch failed"));

    run_command_with_file(
        Commands::Submission(SubmissionCommand::Up {
            launch: RuntimeLaunchArgs {
                enroot_bin: enroot.display().to_string(),
                apptainer_bin: "apptainer".into(),
                singularity_bin: "singularity".into(),
                huggingface_cli_bin: "huggingface-cli".into(),
                keep_failed_prep: false,
                skip_prepare: true,
                force_rebuild: false,
                no_preflight: false,
            },
            prepare_verbose: false,
            script_out: Some(tmpdir.path().join("submit.sbatch")),
            wrap: Vec::new(),
            sbatch_bin: sbatch_ok.display().to_string(),
            srun_bin: srun.display().to_string(),
            squeue_bin: "squeue".into(),
            sacct_bin: "sacct".into(),
            local: false,
            allow_resume_changes: false,
            resume_diff_only: false,
            dry_run: false,
            detach: true,
            watch_queue: false,
            queue_warn_after: None,
            watch_mode: WatchMode::Auto,
            hold_on_exit: HoldOnExit::Failure,
            notify: None,
            no_receipt: false,
            format: None,
            print_endpoints: false,
            metrics_interval: None,
            no_metrics: false,
            parent_job: None,
            relation: crate::cli::LineageRelationArg::Rerun,
            yes: false,
            remote: None,
            remote_install: RemoteInstallMode::Auto,
        }),
        Some(compose.clone()),
    )
    .expect("submit");
    run_command_with_file(
        Commands::Submission(SubmissionCommand::Up {
            launch: RuntimeLaunchArgs {
                enroot_bin: enroot.display().to_string(),
                apptainer_bin: "apptainer".into(),
                singularity_bin: "singularity".into(),
                huggingface_cli_bin: "huggingface-cli".into(),
                keep_failed_prep: false,
                skip_prepare: true,
                force_rebuild: false,
                no_preflight: true,
            },
            prepare_verbose: false,
            script_out: Some(tmpdir.path().join("submit-no-id.sbatch")),
            wrap: Vec::new(),
            sbatch_bin: no_id_sbatch.display().to_string(),
            srun_bin: srun.display().to_string(),
            squeue_bin: "squeue".into(),
            sacct_bin: "sacct".into(),
            local: false,
            allow_resume_changes: false,
            resume_diff_only: false,
            dry_run: false,
            detach: true,
            watch_queue: false,
            queue_warn_after: None,
            watch_mode: WatchMode::Auto,
            hold_on_exit: HoldOnExit::Failure,
            notify: None,
            no_receipt: false,
            format: None,
            print_endpoints: false,
            metrics_interval: None,
            no_metrics: false,
            parent_job: None,
            relation: crate::cli::LineageRelationArg::Rerun,
            yes: false,
            remote: None,
            remote_install: RemoteInstallMode::Auto,
        }),
        Some(compose.clone()),
    )
    .expect("submit without id");

    run_command(Commands::Lifecycle(LifecycleCommand::Cache {
        command: CacheCommands::List {
            cache_dir: Some(cache_dir.clone()),
            format: None,
        },
    }))
    .expect("cache list");
    run_command(Commands::Lifecycle(LifecycleCommand::Cache {
        command: CacheCommands::List {
            cache_dir: Some(empty_cache),
            format: None,
        },
    }))
    .expect("cache list empty");
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Inspect {
                service: Some("app".into()),
                format: None,
            },
        }),
        Some(compose.clone()),
    )
    .expect("cache inspect");
    let err = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: Some(cache_dir.clone()),
                age: None,
                all_unused: true,
                dry_run: false,
                yes: false,
                format: None,
            },
        }),
        None,
    )
    .expect_err("missing file");
    assert!(err.to_string().contains("--all-unused requires -f/--file"));
    let err = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: Some(cache_dir.clone()),
                age: Some(7),
                all_unused: true,
                dry_run: false,
                yes: false,
                format: None,
            },
        }),
        Some(compose.clone()),
    )
    .expect_err("conflicting strategies");
    assert!(
        err.to_string()
            .contains("cache prune accepts only one strategy at a time")
    );
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: Some(cache_dir),
                age: Some(999),
                all_unused: false,
                dry_run: false,
                yes: true,
                format: None,
            },
        }),
        None,
    )
    .expect("prune age");
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cache {
            command: CacheCommands::Prune {
                cache_dir: None,
                age: None,
                all_unused: true,
                dry_run: false,
                yes: true,
                format: None,
            },
        }),
        Some(compose.clone()),
    )
    .expect("prune all unused");

    // 12345 has no tracked record for this compose file, so cancelling it
    // needs explicit confirmation (a typo would otherwise scancel a stranger's
    // job); without a terminal that is a usage error.
    let untracked = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cancel {
            job_id: Some("12345".into()),
            scancel_bin: scancel_ok.display().to_string(),
            remote: hpc_compose::cli::RemoteArgs { remote: None },
            graceful: false,
            timeout: None,
            yes: false,
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect_err("untracked cancel requires --yes");
    assert!(untracked.to_string().contains("requires --yes"));
    assert_eq!(hpc_compose::exit::exit_code_for(&untracked), 2);
    run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cancel {
            job_id: Some("12345".into()),
            scancel_bin: scancel_ok.display().to_string(),
            remote: hpc_compose::cli::RemoteArgs { remote: None },
            graceful: false,
            timeout: None,
            yes: true,
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect("cancel ok");
    let cancel_err = run_command_with_file(
        Commands::Lifecycle(LifecycleCommand::Cancel {
            job_id: Some("12345".into()),
            scancel_bin: scancel_fail.display().to_string(),
            remote: hpc_compose::cli::RemoteArgs { remote: None },
            graceful: false,
            timeout: None,
            yes: true,
            format: None,
        }),
        Some(compose.clone()),
    )
    .expect_err("cancel fail");
    assert!(
        cancel_err
            .to_string()
            .contains("scancel failed for job 12345")
    );
}

#[test]
fn write_status_snapshot_omits_window_for_non_restart_or_legacy_state() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sqsh"),
            None,
        )],
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let status = StatusSnapshot {
        record,
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: true,
            updated_at: Some(1),
            updated_age_seconds: Some(1),
        },
        services: vec![
            ServiceLogStatus {
                service_name: "ignore".into(),
                failure_policy_mode: Some("ignore".into()),
                restart_count: Some(0),
                max_restarts: Some(0),
                window_seconds: Some(0),
                max_restarts_in_window: Some(0),
                restart_failures_in_window: Some(0),
                last_exit_code: Some(42),
                placement_mode: None,
                nodes: None,
                ntasks: None,
                ntasks_per_node: None,
                nodelist: None,
                status: Some("failed".into()),
                present: true,
                updated_at: Some(1),
                updated_age_seconds: Some(1),
                ..sample_service_status(tmpdir.path().join(".hpc-compose/12345/logs/ignore.log"))
            },
            ServiceLogStatus {
                service_name: "legacy".into(),
                failure_policy_mode: Some("restart_on_failure".into()),
                restart_count: Some(1),
                max_restarts: Some(3),
                window_seconds: None,
                max_restarts_in_window: None,
                restart_failures_in_window: None,
                last_exit_code: Some(17),
                started_at: None,
                ready_at: None,
                finished_at: None,
                stop_reason: None,
                duration_seconds: None,
                assertions: None,
                placement_mode: None,
                nodes: None,
                ntasks: None,
                ntasks_per_node: None,
                nodelist: None,
                status: Some("failed".into()),
                present: true,
                updated_at: Some(1),
                updated_age_seconds: Some(1),
                path: tmpdir.path().join(".hpc-compose/12345/logs/legacy.log"),
                log_path: None,
                step_name: None,
                launch_index: None,
                launcher_pid: None,
                healthy: None,
                completed_successfully: None,
                readiness_configured: None,
            },
        ],
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut status_out = Vec::new();
    write_status_snapshot(&mut status_out, &StyleContext::plain(), &status, None).expect("status");
    let status_text = String::from_utf8(status_out).expect("utf8");
    let policies: Vec<String> = status_text
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix("failure policy:"))
        .map(|value| value.trim().to_string())
        .collect();
    // Neither a non-restart policy nor legacy state without window fields
    // renders a restart window.
    assert_eq!(policies, ["ignore", "restart_on_failure"], "{status_text}");
    assert!(!status_text.contains("window"), "{status_text}");
    let lines = normalized_lines(&status_text);
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("ignore failed ") && line.contains(" 42 0 ")),
        "{status_text}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("legacy failed ") && line.contains(" 17 1/3 ")),
        "{status_text}"
    );
}

#[test]
fn inspect_tree_preserves_indentation_for_root_descendants() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = write_compose(
        tmpdir.path(),
        r#"
name: demo
slurm:
  cache_dir: ./cache
services:
  root:
    image: redis:7
    command: /bin/true
  child:
    image: redis:7
    command: /bin/true
    depends_on:
      root:
        condition: service_started
  grandchild:
    image: redis:7
    command: /bin/true
    depends_on:
      child:
        condition: service_started
"#,
    );
    let plan = crate::commands::load::load_plan_from_path(&compose).expect("plan");
    let runtime_plan = hpc_compose::runtime_plan::build_runtime_plan(&plan);
    let mut out = Vec::new();
    write_plan_inspect_tree(
        &mut out,
        &StyleContext::for_test(false, true),
        &plan,
        &PlanInspection::new(&runtime_plan, &BTreeSet::new()),
    )
    .expect("tree");
    let text = String::from_utf8(out).expect("utf8");
    let lines: Vec<&str> = text.lines().collect();

    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("    └── ") && line.contains("child")),
        "{text}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("        └── ") && line.contains("grandchild")),
        "{text}"
    );

    // ASCII terminals get same-width connectors, so indentation is identical.
    let mut ascii = Vec::new();
    write_plan_inspect_tree(
        &mut ascii,
        &StyleContext::plain(),
        &plan,
        &PlanInspection::new(&runtime_plan, &BTreeSet::new()),
    )
    .expect("ascii tree");
    let ascii = String::from_utf8(ascii).expect("utf8");
    assert!(
        ascii
            .lines()
            .any(|line| line.starts_with("        \\-- ") && line.contains("grandchild")),
        "{ascii}"
    );
    assert!(ascii.is_ascii(), "{ascii}");
}

#[test]
fn runtime_presence_label_covers_all_combinations() {
    assert_eq!(runtime_presence_label(true, true), "runtime+legacy");
    assert_eq!(runtime_presence_label(true, false), "runtime");
    assert_eq!(runtime_presence_label(false, true), "legacy");
    assert_eq!(runtime_presence_label(false, false), "missing");
}

#[test]
fn csv_field_and_format_tres_map_quote_and_join() {
    assert_eq!(csv_field("plain"), "\"plain\"");
    assert_eq!(csv_field("a\"b"), "\"a\"\"b\"");
    assert_eq!(csv_field(""), "\"\"");

    let mut map = std::collections::BTreeMap::new();
    map.insert("gres/gpu".to_string(), "1".to_string());
    map.insert("cpu".to_string(), "4".to_string());
    assert_eq!(format_tres_map(&map), "cpu=4;gres/gpu=1");
    assert_eq!(format_tres_map(&std::collections::BTreeMap::new()), "");
}

#[test]
fn csv_floats_keep_six_decimals_while_text_uses_two() {
    assert_eq!(format_optional_f64(None), None);
    assert_eq!(format_optional_f64(Some(1.5)).as_deref(), Some("1.500000"));
    assert_eq!(format_optional_f64(Some(0.0)).as_deref(), Some("0.000000"));
    assert_eq!(format_decimal(1.5), "1.50");
}

#[test]
fn dot_escape_escapes_graphviz_special_characters() {
    assert_eq!(dot_escape("plain"), "plain");
    assert_eq!(dot_escape("a\"b"), "a\\\"b");
    assert_eq!(dot_escape("a\\b"), "a\\\\b");
    assert_eq!(dot_escape("a\nb\tc\rd"), "a\\nb\\tc\\rd");
}

#[test]
fn readiness_endpoint_preserves_exact_authority_parsing_contract() {
    let cases = [
        ("http://node02:9000/health", ("node02".to_string(), 9000)),
        ("https://x/", ("x".to_string(), 443)),
        ("http://y/", ("y".to_string(), 80)),
        (
            "https://user:pass@host.example:8443/p",
            ("host.example".to_string(), 8443),
        ),
        (
            "http://[2001:db8::7]:8080/",
            ("2001:db8::7".to_string(), 8080),
        ),
        ("https://[2001:db8::7]/", ("2001:db8::7".to_string(), 443)),
        ("garbage", ("<host>".to_string(), 80)),
        ("https://[2001:db8::7", ("<host>".to_string(), 443)),
    ];

    for (url, expected) in cases {
        let endpoint = crate::readiness_analysis::readiness_endpoint(&ReadinessSpec::Http {
            url: url.to_string(),
            status_code: 200,
            timeout: None,
        })
        .expect("HTTP has an endpoint");
        assert_eq!(
            (endpoint.host, endpoint.port),
            expected,
            "authority case {url:?}"
        );
    }
}

#[test]
fn readiness_http_authority_policies_preserve_their_intentional_distinctions() {
    let cases = [
        // Missing/empty authorities are classified as implicit-localhost, while
        // endpoint presentation degrades to its host placeholder.
        ("http:///health", true, ("<host>".to_string(), 80)),
        ("http://user@/health", true, ("<host>".to_string(), 80)),
        // Empty hosts are present-but-not-local to the locality classifier and
        // remain empty in the descriptive endpoint.
        ("http://:8080/health", false, (String::new(), 8080)),
        ("http://[]:8081/health", false, (String::new(), 8081)),
        // Bracket handling deliberately ignores trailing authority garbage in
        // both policies, but endpoint presentation falls back to the default
        // port when the bytes after `]` are not an immediate `:<port>`.
        ("http://[::1]:8082/health", true, ("::1".to_string(), 8082)),
        (
            "http://[::1]trailing:8083/health",
            true,
            ("::1".to_string(), 80),
        ),
        ("http://[::1", true, ("<host>".to_string(), 80)),
        // Invalid ports do not affect locality and fall back to the scheme's
        // endpoint default.
        (
            "https://node.invalid:nope/health",
            false,
            ("node.invalid".to_string(), 443),
        ),
        // The endpoint scheme default is intentionally case-sensitive.
        (
            "HTTPS://secure.example/health",
            false,
            ("secure.example".to_string(), 80),
        ),
        // Both policies strip the final userinfo prefix before examining host.
        (
            "https://user:pass@localhost/health",
            true,
            ("localhost".to_string(), 443),
        ),
    ];

    for (url, implicit_localhost, endpoint) in cases {
        let readiness = ReadinessSpec::Http {
            url: url.to_string(),
            status_code: 200,
            timeout: None,
        };
        assert_eq!(
            crate::readiness_analysis::readiness_uses_implicit_localhost(Some(&readiness)),
            implicit_localhost,
            "locality case {url:?}"
        );
        let derived = crate::readiness_analysis::readiness_endpoint(&readiness)
            .expect("HTTP has an endpoint");
        assert_eq!(
            (derived.host, derived.port),
            endpoint,
            "endpoint case {url:?}"
        );
    }
}

#[test]
fn submit_endpoints_preserve_service_order_variants_and_original_url_bytes() {
    let service = |name: &str, readiness: Option<ReadinessSpec>| {
        let mut service = runtime_service(
            ImageSource::Remote("docker://example.invalid/image:tag".into()),
            PathBuf::from("/cache/image.sqsh"),
            None,
        );
        service.name = name.to_string();
        service.readiness = readiness;
        service
    };
    let original_url = "HTTPS://user:pass@[2001:db8::7]:nope/health?x=%2F";
    let plan = RuntimePlan {
        name: "readiness-endpoints".into(),
        cache_dir: PathBuf::from("/cache"),
        runtime: hpc_compose::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            service(
                "sleep",
                Some(ReadinessSpec::Sleep {
                    duration: crate::spec::SpecDuration(1),
                }),
            ),
            service(
                "tcp-implicit",
                Some(ReadinessSpec::Tcp {
                    host: None,
                    port: 7001,
                    timeout: Some(crate::spec::SpecDuration(2)),
                }),
            ),
            service(
                "log",
                Some(ReadinessSpec::Log {
                    pattern: "ready".into(),
                    timeout: None,
                }),
            ),
            service(
                "http-original",
                Some(ReadinessSpec::Http {
                    url: original_url.into(),
                    status_code: 204,
                    timeout: Some(crate::spec::SpecDuration(3)),
                }),
            ),
            service(
                "tcp-explicit",
                Some(ReadinessSpec::Tcp {
                    host: Some("node02".into()),
                    port: 7002,
                    timeout: None,
                }),
            ),
            service("none", None),
        ],
    };

    let endpoints = build_submit_endpoints(&plan);
    assert_eq!(endpoints.len(), 3, "Sleep, Log, and None are excluded");
    assert_eq!(endpoints[0].service, "tcp-implicit");
    assert_eq!(endpoints[0].host, "<host>");
    assert_eq!(endpoints[0].port, 7001);
    assert_eq!(endpoints[0].url, None);
    assert_eq!(endpoints[1].service, "http-original");
    assert_eq!(endpoints[1].host, "2001:db8::7");
    assert_eq!(endpoints[1].port, 80);
    assert_eq!(endpoints[1].url.as_deref(), Some(original_url));
    assert_eq!(endpoints[2].service, "tcp-explicit");
    assert_eq!(endpoints[2].host, "node02");
    assert_eq!(endpoints[2].port, 7002);
    assert_eq!(endpoints[2].url, None);
}

#[test]
fn submit_next_commands_parameterizes_job_id_and_suggests_cancel_not_down() {
    let with_id = submit_next_commands(Some("12345"), true, "");
    assert_eq!(
        with_id,
        vec![
            "hpc-compose status --job-id 12345".to_string(),
            "hpc-compose logs --job-id 12345 --follow".to_string(),
            "hpc-compose stats --job-id 12345".to_string(),
            "hpc-compose artifacts --job-id 12345".to_string(),
            "hpc-compose pull --job-id 12345".to_string(),
            "hpc-compose cancel --job-id 12345".to_string(),
        ]
    );
    // Routine hints must never suggest destructive `down` (which deletes logs).
    assert!(
        with_id.iter().all(|c| !c.starts_with("hpc-compose down")),
        "routine hints must not suggest destructive down: {with_id:?}"
    );
    // artifacts (cluster export) and pull (laptop) both precede cancel.
    let artifacts = with_id
        .iter()
        .position(|c| c.starts_with("hpc-compose artifacts"))
        .expect("artifacts present");
    let pull = with_id
        .iter()
        .position(|c| c.starts_with("hpc-compose pull"))
        .expect("pull present");
    let cancel = with_id
        .iter()
        .position(|c| c == "hpc-compose cancel --job-id 12345")
        .expect("cancel present");
    assert!(artifacts < pull, "artifacts must precede pull");
    assert!(pull < cancel, "pull must precede cancel");

    // Without a configured export_dir the export step is omitted (it would bail).
    let no_export = submit_next_commands(Some("12345"), false, "");
    assert!(
        no_export
            .iter()
            .all(|c| !c.starts_with("hpc-compose artifacts") && !c.starts_with("hpc-compose pull")),
        "artifacts hint must be gated on a configured export_dir: {no_export:?}"
    );

    // Without a job id, no --job-id is appended to any suggestion.
    let without_id = submit_next_commands(None, true, "");
    assert!(without_id.iter().all(|c| !c.contains("--job-id")));
    assert!(without_id.contains(&"hpc-compose status".to_string()));
    assert!(without_id.contains(&"hpc-compose artifacts".to_string()));
    assert!(without_id.contains(&"hpc-compose cancel".to_string()));
}

#[test]
fn print_next_steps_is_noop_when_empty() {
    // Empty list prints nothing and does not panic.
    print_next_steps(&[]);
}

#[test]
fn inspect_next_commands_omit_status_and_down_and_omit_cancel_when_terminal() {
    let cmds = inspect_next_commands(Some("777"), true, "");
    assert!(
        cmds.iter().all(|c| !c.starts_with("hpc-compose status")),
        "inspect hints must not re-suggest status: {cmds:?}"
    );
    assert!(
        cmds.iter().all(|c| !c.starts_with("hpc-compose down")),
        "inspect hints must never suggest destructive down: {cmds:?}"
    );
    assert!(cmds.contains(&"hpc-compose stats --job-id 777".to_string()));
    assert!(cmds.contains(&"hpc-compose artifacts --job-id 777".to_string()));
    assert!(cmds.contains(&"hpc-compose pull --job-id 777".to_string()));
    assert!(cmds.contains(&"hpc-compose logs --job-id 777 --follow".to_string()));
    assert!(cmds.contains(&"hpc-compose cancel --job-id 777".to_string()));
    assert!(
        inspect_next_commands(Some("777"), false, "")
            .iter()
            .all(|c| !c.starts_with("hpc-compose artifacts") && !c.starts_with("hpc-compose pull")),
        "artifacts hint must be gated on a configured export_dir"
    );

    // Terminal jobs omit --follow, cancel, and down while keeping post-run inspection.
    let terminal = inspect_next_commands_for_state(Some("777"), true, "", JobStage::Failed);
    assert!(
        terminal.iter().all(|c| {
            !c.contains("--follow")
                && !c.starts_with("hpc-compose cancel")
                && !c.starts_with("hpc-compose down")
        }),
        "terminal hints must not suggest follow, cancel, or down: {terminal:?}"
    );
    assert!(terminal.contains(&"hpc-compose logs --job-id 777".to_string()));
    assert!(terminal.contains(&"hpc-compose stats --job-id 777".to_string()));
    assert!(terminal.contains(&"hpc-compose artifacts --job-id 777".to_string()));
    assert!(terminal.contains(&"hpc-compose pull --job-id 777".to_string()));
}

#[test]
fn archive_inspect_next_commands_omit_live_and_mutating_hints() {
    let cmds = archive_inspect_next_commands(Some("777"), Path::new("/tmp/my archive"));
    assert!(
        cmds.iter()
            .all(|c| !c.contains("--follow") && !c.starts_with("hpc-compose down")),
        "archive hints must never suggest live follow or mutating down: {cmds:?}"
    );
    assert!(
        cmds.contains(
            &"hpc-compose logs --archive-root '/tmp/my archive' --job-id 777".to_string()
        )
    );
    assert!(
        cmds.contains(
            &"hpc-compose stats --archive-root '/tmp/my archive' --job-id 777".to_string()
        )
    );
    assert!(
        cmds.contains(&"hpc-compose ps --archive-root '/tmp/my archive' --job-id 777".to_string())
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: Vec::new(),
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let mut failed_status = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "FAILED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        },
        queue_diagnostics: None,
        log_dir: PathBuf::from("/tmp/logs"),
        batch_log: BatchLogStatus {
            path: PathBuf::from("/tmp/slurm-12345.out"),
            present: true,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: Vec::new(),
        array: None,
        telemetry_coverage: Vec::new(),
        watchdog: None,
        verification: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut failed_service = sample_service_status(PathBuf::from("/tmp/logs/app.log"));
    failed_service.service_name = "app".into();
    failed_service.status = Some("failed".into());
    failed_service.last_exit_code = Some(127);
    failed_status.services.push(failed_service.clone());

    let mut out = Vec::new();
    write_status_snapshot(
        &mut out,
        &StyleContext::plain(),
        &failed_status,
        Some(DiagnosisContext::Archive(Path::new("/tmp/bundle"))),
    )
    .expect("archived status");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("likely cause"), "{text}");
    assert!(
        text.contains("hpc-compose logs --archive-root /tmp/bundle --job-id 12345 --service app"),
        "{text}"
    );
    assert!(!text.contains("--follow"), "{text}");

    let node_fail_ps = PsSnapshot {
        record,
        scheduler: SchedulerStatus {
            state: "NODE_FAIL".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        },
        queue_diagnostics: None,
        log_dir: PathBuf::from("/tmp/logs"),
        services: vec![failed_service],
        attempt: None,
        is_resume: None,
        resume_dir: None,
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut ps_out = Vec::new();
    write_ps_snapshot(
        &mut ps_out,
        &StyleContext::plain(),
        &node_fail_ps,
        false,
        Some(DiagnosisContext::Archive(Path::new("/tmp/bundle"))),
    )
    .expect("archived ps");
    let ps_text = String::from_utf8(ps_out).expect("utf8");
    assert!(ps_text.contains("likely cause"), "{ps_text}");
    assert!(!ps_text.contains("next:"), "{ps_text}");
    assert!(!ps_text.contains("hpc-compose up"), "{ps_text}");
}

#[test]
fn service_row_is_failed_ignores_cleanup_stop_reason_and_diagnosis_substitutes_job_id() {
    let mut row = sample_service_status(PathBuf::from("/tmp/server.log"));
    row.service_name = "server".into();
    row.last_exit_code = Some(143);
    row.status = Some("stopped".into());
    row.stop_reason = Some("cleanup".into());
    assert!(!row.is_failed());
    assert!(ServiceLogStatus::first_failed(std::slice::from_ref(&row)).is_none());

    row.stop_reason = None;
    row.status = Some("running".into());
    assert!(
        !row.is_failed(),
        "active retry still has the prior exit code"
    );
    row.status = Some("failed".into());
    assert!(row.is_failed());
    assert_eq!(
        ServiceLogStatus::first_failed(std::slice::from_ref(&row)).map(|s| s.service_name.as_str()),
        Some("server")
    );

    let held = crate::terminal_state::diagnose_run("PENDING", None, Some("JobHeldUser"))
        .expect("held diagnosis")
        .with_job_id("42");
    assert!(held.fix.contains("scontrol release 42"), "{}", held.fix);
    assert!(!held.fix.contains("<job-id>"), "{}", held.fix);
}

#[test]
fn spec_next_commands_preserve_the_checked_compose_file() {
    let file = Path::new("/tmp/hpc compose/demo'spec.yaml");
    let validate = validate_next_commands(Some(file), "");
    assert_eq!(
        validate,
        vec![
            "hpc-compose plan -f '/tmp/hpc compose/demo'\\''spec.yaml'".to_string(),
            "hpc-compose preflight -f '/tmp/hpc compose/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up --dry-run -f '/tmp/hpc compose/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up -f '/tmp/hpc compose/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string(),
        ]
    );

    let ready = ready_to_run_next_commands(Some(file), "");
    assert_eq!(
        ready,
        vec!["hpc-compose up -f '/tmp/hpc compose/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string()]
    );

    assert_eq!(
        validate_next_commands(None, ""),
        vec![
            "hpc-compose plan".to_string(),
            "hpc-compose preflight".to_string(),
            "hpc-compose up --dry-run".to_string(),
            "hpc-compose up # submits one Slurm job and may consume quota".to_string(),
        ]
    );
}

#[test]
fn display_shell_quote_and_exact_spec_hints_preserve_conditional_quoting() {
    assert_eq!(
        quote_if_needed_for_display("safe-token_1/path.yaml"),
        "safe-token_1/path.yaml"
    );
    assert_eq!(quote_if_needed_for_display("two words"), "'two words'");
    assert_eq!(quote_if_needed_for_display("demo'spec"), "'demo'\\''spec'");
    assert_eq!(quote_if_needed_for_display("job:17"), "job:17");
    assert_eq!(quote_if_needed_for_display(""), "");

    let file = Path::new("/tmp/team dir/demo'spec.yaml");
    assert_eq!(
        validate_next_commands(Some(file), ""),
        vec![
            "hpc-compose plan -f '/tmp/team dir/demo'\\''spec.yaml'".to_string(),
            "hpc-compose preflight -f '/tmp/team dir/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up --dry-run -f '/tmp/team dir/demo'\\''spec.yaml'".to_string(),
            "hpc-compose up -f '/tmp/team dir/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string(),
        ]
    );
    assert_eq!(
        ready_to_run_next_commands(Some(file), ""),
        vec!["hpc-compose up -f '/tmp/team dir/demo'\\''spec.yaml' # submits one Slurm job and may consume quota".to_string()]
    );
}

#[test]
fn command_argument_quoting_preserves_its_allowlist_and_empty_contract() {
    assert_eq!(shell_quote_arg(""), "");
    assert_eq!(shell_quote_arg("key=value,next"), "key=value,next");
    assert_eq!(shell_quote_arg("two words"), "'two words'");
    assert_eq!(shell_quote_arg("it's"), "'it'\\''s'");
}

#[test]
fn smoke_test_and_mpi_smoke_output_render_text_and_json_branches() {
    use super::doctor::{MpiSmokeSubmitResult, SmokeCheckRecord, SmokeCheckStatus};
    use super::runtime::{
        PreemptionTestSummary, SmokePhase, SmokeServiceResult, SmokeTestMode, SmokeTestOutput,
        print_smoke_output, render_smoke_text,
    };

    let passing = SmokeTestOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        mode: SmokeTestMode::Smoke,
        ok: true,
        backend: SubmissionBackend::Slurm,
        compose_file: PathBuf::from("compose.yaml"),
        job_id: "12345".into(),
        script_path: PathBuf::from("demo.sbatch"),
        timeout_seconds: 60,
        preemption: None,
        phases: vec![SmokePhase {
            name: "launch",
            status: "ok",
        }],
        services: vec![SmokeServiceResult {
            service_name: "app".into(),
            appeared: true,
            launched: true,
            readiness_configured: false,
            ready: true,
            completed_successfully: true,
            last_exit_code: Some(0),
            status: Some("completed".into()),
            failures: Vec::new(),
        }],
        failure_reason: None,
    };
    let pass_text = render_smoke_text(&passing);
    assert!(pass_text.contains("smoke test passed: 12345"));
    assert!(pass_text.contains("script: demo.sbatch"));
    assert!(pass_text.contains("service app: ok"));
    print_smoke_output(OutputFormat::Text, &passing).expect("text print");
    print_smoke_output(OutputFormat::Json, &passing).expect("json print");

    let failing_preemption = SmokeTestOutput {
        mode: SmokeTestMode::Preemption,
        ok: false,
        preemption: Some(PreemptionTestSummary {
            signal: "USR1".into(),
            signal_target: "batch",
            grace_seconds: 10,
            observed_attempt: Some(2),
            observed_is_resume: Some(true),
        }),
        services: vec![SmokeServiceResult {
            service_name: "trainer".into(),
            appeared: true,
            launched: true,
            readiness_configured: true,
            ready: false,
            completed_successfully: false,
            last_exit_code: Some(1),
            status: Some("failed".into()),
            failures: vec!["assertion failed".into(), "exited 1".into()],
        }],
        failure_reason: Some("trainer failed".into()),
        ..passing
    };
    let fail_text = render_smoke_text(&failing_preemption);
    assert!(fail_text.contains("preemption test failed: 12345"));
    assert!(fail_text.contains("reason: trainer failed"));
    assert!(fail_text.contains(
        "preemption: signal=USR1 target=batch grace=10s observed_attempt=2 is_resume=true"
    ));
    assert!(fail_text.contains("service trainer: assertion failed; exited 1"));

    let mpi_result = MpiSmokeSubmitResult {
        success: false,
        status: Some(2),
        stdout: "hello".into(),
        stderr: "warn".into(),
        service_log: Some("rank 0 failed".into()),
        checks: vec![
            SmokeCheckRecord {
                name: "mpi_ranks".into(),
                status: SmokeCheckStatus::Passed,
                reason: "ok".into(),
                stdout: String::new(),
                stderr: String::new(),
            },
            SmokeCheckRecord {
                name: "fabric".into(),
                status: SmokeCheckStatus::Skipped,
                reason: "not enabled".into(),
                stdout: String::new(),
                stderr: String::new(),
            },
        ],
        timed_out: true,
    };
    let rendered = mpi_result.render_text();
    assert!(rendered.contains("submit: failed"));
    assert!(rendered.contains("timeout: yes"));
    assert!(rendered.contains("exit status: 2"));
    assert!(rendered.contains("stdout:\nhello\n"));
    assert!(rendered.contains("stderr:\nwarn\n"));
    assert!(rendered.contains("service log:\nrank 0 failed\n"));
    assert!(rendered.contains("  mpi_ranks: passed (ok)\n"));
    assert!(rendered.contains("  fabric: skipped (not enabled)\n"));
}

#[test]
fn ps_and_array_tables_end_with_a_newline() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sqsh"),
            None,
        )],
    };
    let scheduler = SchedulerStatus {
        state: "RUNNING".into(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let ps = hpc_compose::job::PsSnapshot {
        record: submission_record(tmpdir.path(), &plan, "12345"),
        scheduler,
        queue_diagnostics: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        services: Vec::new(),
        attempt: None,
        is_resume: None,
        resume_dir: None,
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut out = Vec::new();
    write_ps_snapshot(&mut out, &StyleContext::plain(), &ps, false, None).expect("ps");
    let rendered = String::from_utf8(out).expect("utf8");
    assert!(rendered.ends_with('\n'), "ps table must end with a newline");

    let array = hpc_compose::job::ArrayStatusSnapshot {
        available: true,
        reason: None,
        parent_job_id: "12345".into(),
        filtered_task_id: None,
        tasks: vec![hpc_compose::job::ArrayTaskStatus {
            task_id: Some(0),
            job_id_raw: "12345_0".into(),
            state: "COMPLETED".into(),
            exit_code: Some("0:0".into()),
            elapsed_seconds: None,
            elapsed: None,
            reason: None,
            source: SchedulerSource::Sacct,
        }],
        state_counts: BTreeMap::from([("COMPLETED".to_string(), 1)]),
        rerun_array: None,
    };
    let mut out = Vec::new();
    write_array_status(&mut out, &StyleContext::plain(), &array).expect("array");
    let rendered = String::from_utf8(out).expect("utf8");
    assert!(
        rendered.ends_with('\n'),
        "array table must end with a newline"
    );
}

#[test]
fn plan_inspect_reports_the_configured_runtime_backend() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig {
            backend: crate::spec::RuntimeBackend::Apptainer,
            ..crate::spec::RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sif"),
            None,
        )],
    };
    let mut out = Vec::new();
    write_plan_inspect(
        &mut out,
        &StyleContext::plain(),
        &PlanInspection::new(&plan, &BTreeSet::new()),
        false,
    )
    .expect("inspect");
    let rendered = String::from_utf8(out).expect("utf8");
    // Defaults and paths wait for `-v`.
    assert_eq!(kv_value(&rendered, "cache dir"), None, "{rendered}");
    assert!(!rendered.contains("NTASKS"), "{rendered}");
    assert_eq!(
        kv_value(&rendered, "runtime").as_deref(),
        Some("apptainer"),
        "inspect must report the real backend:\n{rendered}"
    );
}

/// Lines with runs of whitespace collapsed, so table assertions do not depend
/// on column widths.
fn normalized_lines(text: &str) -> Vec<String> {
    text.lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect()
}

/// Value of the first aligned `key:  value` line, with surrounding padding
/// removed, so assertions do not depend on the key column width.
fn kv_value(text: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}:");
    text.lines().find_map(|line| {
        line.trim_start()
            .strip_prefix(&prefix)
            .map(|value| value.trim().to_string())
    })
}

#[test]
fn submit_result_is_one_headline_with_aligned_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let latest = tmpdir.path().join(".hpc-compose/latest.json");
    let script = tmpdir.path().join("job.sbatch");
    let tracked = SubmitResult {
        plan: &plan,
        script_path: &script,
        record: Some(&record),
        tracked_metadata_path: Some(&latest),
        verb: "submitted",
        command_context: "",
    };
    let render = |style: &StyleContext, result: &SubmitResult<'_>| {
        let mut out = Vec::new();
        write_submit_result(&mut out, style, result, true).expect("submit result");
        String::from_utf8(out).expect("utf8")
    };

    let text = render(&StyleContext::plain(), &tracked);
    assert!(
        text.starts_with("+ Job 12345 submitted  (1 service)\n"),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "script"),
        Some(script.display().to_string())
    );
    assert!(
        kv_value(&text, "logs").is_some_and(|logs| logs.ends_with("/12345/logs/")),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "cache"),
        Some(plan.cache_dir.display().to_string())
    );
    assert_eq!(kv_value(&text, "track"), Some(latest.display().to_string()));
    // Slurm jobs log through sbatch; only local launches name a batch log.
    assert!(kv_value(&text, "batch log").is_none(), "{text}");
    assert!(!text.contains("Submitted batch job"));

    let untracked = render(
        &StyleContext::for_test(false, true),
        &SubmitResult {
            record: None,
            tracked_metadata_path: None,
            ..tracked
        },
    );
    assert!(
        untracked.starts_with("\u{2713} Job submitted  (1 service)\n"),
        "{untracked}"
    );
    assert!(kv_value(&untracked, "logs").is_none());
    assert!(kv_value(&untracked, "track").is_none());

    let colored = render(&StyleContext::for_test(true, false), &tracked);
    assert!(
        colored.starts_with(
            "\u{1b}[32m+\u{1b}[39m Job \u{1b}[1m12345\u{1b}[0m submitted  \u{1b}[2m(1 service)\u{1b}[0m\n"
        ),
        "{colored:?}"
    );
    assert_eq!(strip_ansi(&colored), text);
}

#[test]
fn dry_run_result_names_the_skipped_step() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let script = tmpdir.path().join("job.sbatch");
    for (local, headline) in [
        (
            false,
            "+ Dry run: script rendered, sbatch submission skipped  (1 service)",
        ),
        (
            true,
            "+ Dry run: script rendered, local launch skipped  (1 service)",
        ),
    ] {
        let mut out = Vec::new();
        write_dry_run_result(
            &mut out,
            &StyleContext::plain(),
            &DryRunView {
                plan: &plan,
                script_path: &script,
                script_line_count: Some(42),
                local,
                details: false,
            },
        )
        .expect("dry run");
        let brief = String::from_utf8(std::mem::take(&mut out)).expect("utf8");
        for hidden in ["cache", "backend", "note"] {
            assert_eq!(kv_value(&brief, hidden), None, "{brief}");
        }
        write_dry_run_result(
            &mut out,
            &StyleContext::plain(),
            &DryRunView {
                plan: &plan,
                script_path: &script,
                script_line_count: Some(42),
                local,
                details: true,
            },
        )
        .expect("dry run");
        let text = String::from_utf8(out).expect("utf8");
        assert_eq!(text.lines().next(), Some(headline));
        assert_eq!(
            kv_value(&text, "script"),
            Some(script.display().to_string())
        );
        assert_eq!(
            kv_value(&text, "cache"),
            Some(plan.cache_dir.display().to_string())
        );
        // Only a Slurm submission has an allocation to summarize.
        assert_eq!(text.contains("Allocation:"), !local, "{text}");
        if !local {
            assert_eq!(kv_value(&text, "nodes"), Some("1".to_string()));
            assert_eq!(kv_value(&text, "services"), Some("1 (app)".to_string()));
            assert_eq!(
                kv_value(&text, "backend"),
                Some(plan.runtime.backend.as_str().to_string())
            );
        }
    }
}

#[test]
fn allocation_summary_reports_requested_resources_and_cluster_defaults() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let mut plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    plan.slurm.partition = None;
    plan.slurm.mem = None;
    plan.slurm.time = None;
    plan.slurm.gpus = None;
    plan.slurm.gpus_per_node = None;
    plan.slurm.gres = None;
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["partition"], "cluster default");
    assert_eq!(rows["mem"], "cluster default");
    assert_eq!(rows["time"], "cluster default");
    assert_eq!(rows["gpus"], "none");

    plan.slurm.partition = Some("gpu".into());
    plan.slurm.nodes = Some(2);
    plan.slurm.gpus_per_node = Some(4);
    plan.slurm.mem = Some("64G".into());
    plan.slurm.time = Some("02:00:00".into());
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["partition"], "gpu");
    assert_eq!(rows["nodes"], "2");
    assert_eq!(rows["gpus"], "4 per node");
    assert_eq!(rows["mem"], "64G");
    assert_eq!(rows["time"], "02:00:00");
}

#[test]
fn allocation_summary_lists_every_gpu_and_memory_request() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let mut plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    plan.slurm.gpus = Some(8);
    plan.slurm.gpus_per_node = Some(4);
    plan.slurm.gpus_per_task = Some(1);
    plan.slurm.gres = None;
    plan.slurm.mem = None;
    plan.slurm.mem_per_gpu = Some("40G".into());
    plan.slurm.submit_args = Vec::new();
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["gpus"], "8 total, 4 per node, 1 per task");
    assert_eq!(rows["mem"], "40G per GPU");
    assert!(!rows.contains_key("gres"));

    // A GPU gres replaces the --gpus total in the rendered script.
    plan.slurm.gres = Some("gpu:a100:2".into());
    plan.slurm.gpus_per_node = None;
    plan.slurm.gpus_per_task = None;
    plan.slurm.mem_per_gpu = None;
    plan.slurm.submit_args = vec!["--mem-per-cpu=2G".into()];
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["gpus"], "gres gpu:a100:2");
    assert_eq!(rows["mem"], "2G per CPU");

    // A non-GPU gres gets its own row; the split `--mem-per-cpu VALUE` form
    // is read too.
    plan.slurm.gres = Some("nvme:1".into());
    plan.slurm.gpus = None;
    plan.slurm.mem = Some("64G".into());
    plan.slurm.submit_args = vec!["--mem-per-cpu".into(), "3G".into()];
    let rows: BTreeMap<_, _> = allocation_summary_rows(&plan).into_iter().collect();
    assert_eq!(rows["gpus"], "none");
    assert_eq!(rows["gres"], "nvme:1");
    assert_eq!(rows["mem"], "64G, 3G per CPU");
}

#[test]
fn interpolation_variables_render_as_a_table_with_human_sources() {
    let vars = BTreeMap::from([
        ("CACHE".to_string(), "/shared/cache".to_string()),
        ("TOKEN".to_string(), "<redacted>".to_string()),
    ]);
    let sources = BTreeMap::from([
        ("CACHE".to_string(), ValueSource::Compose),
        ("TOKEN".to_string(), ValueSource::Secret),
    ]);
    let mut out = Vec::new();
    write_interpolation_vars(&mut out, &StyleContext::plain(), &vars, &sources).expect("variables");
    assert_eq!(
        String::from_utf8(out).expect("utf8"),
        concat!(
            "VARIABLE  VALUE          SOURCE\n",
            "CACHE     /shared/cache  compose .env\n",
            "TOKEN     <redacted>     secret\n",
        )
    );

    let mut empty = Vec::new();
    write_interpolation_vars(
        &mut empty,
        &StyleContext::plain(),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .expect("empty variables");
    assert_eq!(
        String::from_utf8(empty).expect("utf8"),
        "the compose file references no interpolation variables\n"
    );
}

#[test]
fn diff_matrix_text_and_json_carry_the_recorded_notes_which_say_telemetry_uptime() {
    let recorded = [
        "incomplete telemetry on job(s) 11, 12; treat integrated metrics on degraded runs as lower bounds",
        "unequal telemetry uptime across compared runs",
        "jobs were built from different commits",
    ];
    let report = JobMatrixReport {
        runs: Vec::new(),
        rows: Vec::new(),
        phase_summaries: Vec::new(),
        notes: recorded.iter().map(ToString::to_string).collect(),
        evidence: Vec::new(),
    };

    let mut out = Vec::new();
    write_job_matrix_report(&mut out, &StyleContext::plain(), &report).expect("matrix text");
    let text = String::from_utf8(out).expect("utf8");
    let note_lines: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("note: "))
        .collect();
    assert_eq!(
        note_lines,
        [
            "note: incomplete telemetry on job(s) 11, 12; treat integrated metrics on degraded runs as lower bounds",
            "note: unequal telemetry uptime across compared runs",
            "note: jobs were built from different commits",
        ],
        "{text}"
    );
    assert!(!text.contains("coverage"), "{text}");

    // The notes are values of `diff --format json` too, word for word; the
    // numbers behind the evidence rows are not part of the serialized report.
    let json = serde_json::to_value(&report).expect("matrix json");
    assert_eq!(json["notes"], serde_json::json!(recorded));
    assert!(json.get("evidence").is_none(), "{json}");
}

#[test]
fn hint_context_only_leaves_exact_job_id_placeholder_unquoted() {
    let ctx = HintContext::default();
    assert_eq!(
        ctx.format_command("status", Some("<job-id>"), &[]),
        "hpc-compose status --job-id <job-id>"
    );
    assert_eq!(
        ctx.format_command_posix("status", Some("<job-id>"), &[]),
        "hpc-compose status --job-id <job-id>"
    );
    assert_eq!(
        ctx.format_command("status", Some("<bad;rm -rf />"), &[]),
        "hpc-compose status --job-id '<bad;rm -rf />'"
    );
    assert_eq!(
        ctx.format_command_posix("status", Some("<bad;rm -rf />"), &[]),
        "hpc-compose status --job-id '<bad;rm -rf />'"
    );
}

#[test]
fn stats_summary_floors_near_100_uptime_when_unobserved_seconds_exist() {
    let near_full = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 996.0,
            "uncovered_seconds": 4.0,
            "coverage_ratio": 0.9998,
            "allocation_evidence": "lower_bound"
        }))),
        None,
        None,
    );
    let text = stats_text(&near_full, &StyleContext::plain());
    assert_eq!(
        kv_value(&text, "telemetry uptime").as_deref(),
        Some("99.9% (16m 36s observed, 4s not observed)"),
        "{text}"
    );
}

#[test]
fn remote_status_and_logout_text_handle_empty_lists_lower_bound_and_details() {
    let status = contract::RemoteStatusOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        sessions: vec![
            contract::RemoteSessionStatusEntry {
                profile: Some("cluster".to_string()),
                login_host: "alice@login".to_string(),
                authenticated: true,
                session_state: "authenticated".to_string(),
                freshness: hpc_compose::job::FreshnessLevel::Live,
                reason_kind: None,
                detail: None,
                socket_path: Some("/home/alice/.ssh/cm-test".to_string()),
                socket_present: true,
                control_persist_seconds: Some(600),
                socket_age_seconds: Some(30),
                estimated_expires_in_seconds: Some(570),
                next_command: None,
            },
            contract::RemoteSessionStatusEntry {
                profile: Some("long".to_string()),
                login_host: "alice@very-long-login".to_string(),
                authenticated: false,
                session_state: "controlpath_too_long".to_string(),
                freshness: hpc_compose::job::FreshnessLevel::Offline,
                reason_kind: Some("controlpath_too_long".to_string()),
                detail: Some("use ControlPath=~/.ssh/cm-%C".to_string()),
                socket_path: None,
                socket_present: false,
                control_persist_seconds: None,
                socket_age_seconds: None,
                estimated_expires_in_seconds: None,
                next_command: None,
            },
        ],
    };
    let mut status_out = Vec::new();
    write_remote_status_output(&mut status_out, &status).expect("status text");
    let status_text = String::from_utf8(status_out).expect("utf8");
    assert!(
        status_text.contains("(est. idle window >= 570s remaining)"),
        "{status_text}"
    );
    assert!(
        status_text.contains("long (alice@very-long-login): controlpath_too_long\n"),
        "{status_text}"
    );
    assert!(
        status_text.contains("  detail: use ControlPath=~/.ssh/cm-%C\n"),
        "{status_text}"
    );

    let empty_logout = contract::RemoteLogoutOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        sessions: Vec::new(),
    };
    let mut logout_out = Vec::new();
    write_remote_logout_output(&mut logout_out, &empty_logout).expect("logout text");
    assert_eq!(
        String::from_utf8(logout_out).expect("utf8"),
        "No remote profiles configured.\n"
    );
}

#[test]
fn write_job_inventory_scan_with_total_renders_compact_columns_and_truncation_footer() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let submit = tmpdir.path().join("experiments/train");
    let compose = submit.join("compose.yaml");
    let scan = JobInventoryScan {
        scan_root: tmpdir.path().to_path_buf(),
        jobs: vec![JobInventoryEntry {
            compose_file: compose.clone(),
            compose_metadata_root: submit.join(".hpc-compose"),
            job_id: "98765".to_string(),
            kind: SubmissionKind::Main,
            is_latest: true,
            submitted_at: 100,
            age_seconds: 120,
            submit_dir: submit.clone(),
            record_path: submit.join(".hpc-compose/jobs/98765.json"),
            archived_script_path: None,
            runtime_job_root: submit.join(".hpc-compose/98765"),
            runtime_job_root_present: true,
            legacy_runtime_job_root: submit.join(".hpc-compose/legacy/98765"),
            legacy_runtime_job_root_present: false,
            runtime_cache_dir: submit.join("cache/runtime/98765"),
            runtime_cache_dir_present: false,
            batch_log: submit.join(".hpc-compose/logs/hpc-compose-98765.out"),
            batch_log_managed: true,
            disk_usage_bytes: None,
            lineage: None,
            scheduler_state: Some("COMPLETED".to_string()),
            scheduler_terminal: Some(true),
            attention: None,
            freshness: None,
            display_name: Some("resnet-train".to_string()),
            active_phase: None,
            wall_elapsed_seconds: Some(125),
            wall_limit_seconds: Some(3_600),
            services: Vec::new(),
            telemetry: None,
            failure: None,
        }],
    };
    let mut rendered = Vec::new();
    write_job_inventory_scan(
        &mut rendered,
        &StyleContext::plain(),
        &InventoryView {
            report: &scan,
            disk_usage: false,
            lineage: false,
            total_jobs: 25,
        },
    )
    .expect("render inventory");
    let text = String::from_utf8(rendered).expect("utf8");
    let lines = normalized_lines(&text);
    assert!(
        lines
            .iter()
            .any(|line| line == "JOB NAME STATE AGE WALL DIR"),
        "{text}"
    );
    assert!(
        lines.iter().any(|line| {
            line.contains("98765 resnet-train + COMPLETED")
                && line.contains("2m 05s / 1h")
                && line.ends_with(" experiments/train latest")
        }),
        "{text}"
    );
    assert!(
        text.contains(
            "Showing 1 of 25 tracked jobs (newest first). Pass --all or --limit N to view more."
        ),
        "{text}"
    );
}

#[test]
fn pairwise_diff_text_renders_exit_status_and_metrics_with_bounds_and_notes() {
    use hpc_compose::job::{JobDiffMetricChange, JobDiffReport, JobDiffSide};

    let side = |job_id: &str| JobDiffSide {
        job_id: job_id.to_string(),
        submitted_at: 100,
        compose_file: PathBuf::from("compose.yaml"),
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        scheduler_state: Some("COMPLETED".to_string()),
        scheduler_failed: Some(false),
        first_failure: None,
        services: Vec::new(),
        provenance: None,
    };
    let report = JobDiffReport {
        left: side("201"),
        right: side("202"),
        outcome_changes: Vec::new(),
        provenance_changes: Vec::new(),
        host_changes: Vec::new(),
        resource_changes: Vec::new(),
        config_changes: Vec::new(),
        metric_changes: vec![
            JobDiffMetricChange {
                metric: "wall_seconds".to_string(),
                label: "wall time".to_string(),
                unit: Some("s".to_string()),
                app_reported: false,
                left: Some(222.0),
                right: Some(127.0),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(-95.0),
                delta_pct: Some(-42.79),
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "gpu_energy_wh".to_string(),
                label: "GPU energy".to_string(),
                unit: Some("Wh".to_string()),
                app_reported: false,
                left: Some(14.3),
                right: Some(6.2),
                left_lower_bound: true,
                right_lower_bound: false,
                delta: None,
                delta_pct: None,
                not_comparable_reason: Some("measured with different sampling (5s vs 30s)".into()),
            },
            JobDiffMetricChange {
                metric: "gpu_util_mean_pct".to_string(),
                label: "GPU utilization".to_string(),
                unit: Some("%".to_string()),
                app_reported: false,
                left: Some(60.0),
                right: Some(57.2),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(-2.8),
                delta_pct: None,
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "peak_gpu_memory_mib".to_string(),
                label: "peak VRAM".to_string(),
                unit: Some("MiB".to_string()),
                app_reported: false,
                left: Some(21_042.0),
                right: Some(21_042.0),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(0.0),
                delta_pct: Some(0.0),
                not_comparable_reason: None,
            },
            JobDiffMetricChange {
                metric: "app.lm_eval_acc".to_string(),
                label: "lm_eval_acc".to_string(),
                unit: Some("ratio".to_string()),
                app_reported: true,
                left: Some(0.688),
                right: Some(0.56),
                left_lower_bound: false,
                right_lower_bound: false,
                delta: Some(-0.128),
                delta_pct: Some(-18.6),
                not_comparable_reason: None,
            },
        ],
        notes: Vec::new(),
    };
    let mut out = Vec::new();
    write_job_diff_report(&mut out, &StyleContext::for_test(false, true), &report)
        .expect("diff text");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("\nExit status:\n"), "{text}");
    assert!(!text.contains("\nOutcome:\n"), "{text}");
    assert!(text.contains("\nMetrics:\n"), "{text}");
    assert!(
        text.contains("3m 42s") && text.contains("2m 07s") && text.contains("(-43%)"),
        "{text}"
    );
    assert!(
        text.contains("≥ 14.3 Wh")
            && text.contains("6.20 Wh")
            && text.contains("not comparable: measured with different sampling (5s vs 30s)"),
        "{text}"
    );
    assert!(text.contains("(-2.8 percentage points)"), "{text}");
    assert!(text.contains("20.5 GiB"), "{text}");
    assert!(
        text.contains("0.688") && text.contains("0.560") && !text.contains("ratio"),
        "{text}"
    );
}

#[test]
fn diff_matrix_formats_coverage_ratio_as_percentage_in_text_while_csv_keeps_raw() {
    let report = JobMatrixReport {
        runs: vec![
            hpc_compose::job::JobMatrixRun {
                job_id: "205".into(),
                submitted_at: 100,
                compose_file: PathBuf::from("compose.yaml"),
                backend: SubmissionBackend::Slurm,
                kind: SubmissionKind::Main,
                scheduler_state: Some("COMPLETED".into()),
                scheduler_failed: Some(false),
            },
            hpc_compose::job::JobMatrixRun {
                job_id: "206".into(),
                submitted_at: 200,
                compose_file: PathBuf::from("compose.yaml"),
                backend: SubmissionBackend::Slurm,
                kind: SubmissionKind::Main,
                scheduler_state: Some("COMPLETED".into()),
                scheduler_failed: Some(false),
            },
        ],
        rows: vec![JobMatrixRow {
            section: "evidence".into(),
            path: "coverage_ratio".into(),
            values: vec![Some("0.9763779527559056".into()), Some("1.00".into())],
        }],
        phase_summaries: Vec::new(),
        notes: Vec::new(),
        evidence: Vec::new(),
    };
    let mut out = Vec::new();
    write_job_matrix_report(&mut out, &StyleContext::plain(), &report).expect("matrix text");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.contains("97.6%"), "{text}");
    assert!(text.contains("100.0%"), "{text}");
    assert!(!text.contains("0.9763779527559056"), "{text}");

    let csv = job_matrix_csv(&report);
    assert!(csv.contains("\"0.9763779527559056\""), "{csv}");
}

#[test]
fn stats_text_context_surfaces_cpu_breakdown_sampling_warning_window_and_no_metrics() {
    use crate::insight::run_telemetry::{
        SamplingAdequacy, SamplingAdequacyTier, derive_cpu_breakdown,
    };

    let summary = run_summary_with(serde_json::json!({
        "observed_seconds": 120.0,
        "uncovered_seconds": 0.0,
        "coverage_ratio": 1.0,
        "allocation_evidence": "complete",
        "queue_wait_seconds": 15,
        "time_to_ready_seconds": 58,
        "wall_seconds": 60,
        "peak_gpu_memory_mib": 21042,
        "cpu_util_pct": {"min": 1.0, "mean": 2.1, "p95": 3.0, "max": 4.0, "sample_count": 20},
        "gpu_energy_joules": 22091.4,
        "gpu_energy_wh": 6.1365,
        "gpu_power_mean_w": 179.6
    }));
    let snapshot = stats_snapshot_of(Some(summary), None, None);
    let breakdown = derive_cpu_breakdown(Some(2.1), Some(32), Some(55.0), Some(99), Some(4));
    let adequacy = SamplingAdequacy {
        tier: SamplingAdequacyTier::Coarse,
        sample_count: 6,
        interval_seconds: 30,
        wall_seconds: Some(120),
        interval_to_wall_ratio: Some(0.25),
        too_few_samples: true,
        rapid_burst_aliasing: false,
        rapid_swing_reversals: 0,
        reversal_rate: 0.0,
        warning: Some(
            "Only 6 samples (every 30s) for a 2m job: short bursts can be missed.".into(),
        ),
        totals_quality_label: "complete (no gaps)",
    };

    let mut out = Vec::new();
    write_stats_snapshot_with_context(
        &mut out,
        &StyleContext::plain(),
        &snapshot,
        &StatsTextContext {
            cpu_breakdown: Some(&breakdown),
            sampling_adequacy: Some(&adequacy),
            cpu_only_job: false,
            windowed: true,
            details: true,
            ..StatsTextContext::default()
        },
    )
    .expect("windowed stats");
    let text = String::from_utf8(out).expect("utf8");
    assert_eq!(
        kv_value(&text, "window length").as_deref(),
        Some("1m"),
        "{text}"
    );
    assert!(kv_value(&text, "wall time").is_none(), "{text}");
    assert!(kv_value(&text, "queue wait").is_none(), "{text}");
    assert!(kv_value(&text, "time to ready").is_none(), "{text}");
    assert_eq!(
        kv_value(&text, "CPU").as_deref(),
        Some("about 0.6 of 4 booked cores busy (14%)"),
        "{text}"
    );
    assert!(
        kv_value(&text, "node CPU (all 32 cores)").is_some(),
        "{text}"
    );
    assert_eq!(
        kv_value(&text, "peak VRAM").as_deref(),
        Some("20.5 GiB"),
        "{text}"
    );
    assert!(
        text.contains("Only 6 samples (every 30s) for a 2m job"),
        "{text}"
    );

    // Summary CSV emits metric,value,unit,notes rows and honors windowed mode (`ANA-27`).
    let mut csv_out = Vec::new();
    write_stats_snapshot_csv_with_window(&mut csv_out, &snapshot, true).expect("summary csv");
    let csv = String::from_utf8(csv_out).expect("utf8");
    assert!(csv.starts_with("metric,value,unit,notes\n"), "{csv}");
    assert!(
        csv.contains("\"window_length_seconds\",\"60\",\"s\",\"window\""),
        "{csv}"
    );
    assert!(!csv.contains("\"queue_wait_seconds\""), "{csv}");
    assert!(
        csv.contains("\"peak_gpu_memory_mib\",\"21042\",\"MiB\",\"20.5 GiB\""),
        "{csv}"
    );

    // No-metrics run says "metrics were off for this run" instead of 0.0% telemetry uptime (`ANA-28`).
    let no_metrics = stats_snapshot_of(
        Some(
            serde_json::from_value(serde_json::json!({
                "observed_seconds": 0.0,
                "uncovered_seconds": 600.0,
                "coverage_ratio": 0.0,
                "idle_gpu_threshold_pct": 5.0,
                "wall_seconds": 600,
                "parsed_jsonl_lines": 0
            }))
            .expect("no-metrics summary"),
        ),
        None,
        None,
    );
    let no_metrics_text = stats_text(&no_metrics, &StyleContext::plain());
    assert_eq!(
        kv_value(&no_metrics_text, "telemetry").as_deref(),
        Some("metrics were off for this run"),
        "{no_metrics_text}"
    );
    assert!(
        kv_value(&no_metrics_text, "telemetry uptime").is_none(),
        "{no_metrics_text}"
    );

    // Lower-bound idle GPU of 0 seconds prints "unknown (only X% measured)" (`ANA-28`).
    let zero_idle_lb = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 40.0,
            "uncovered_seconds": 60.0,
            "coverage_ratio": 0.4,
            "allocation_evidence": "lower_bound",
            "idle_gpu_seconds": 0.0
        }))),
        None,
        None,
    );
    let zero_idle_text = stats_text(&zero_idle_lb, &StyleContext::plain());
    assert_eq!(
        kv_value(&zero_idle_text, "GPU idle").as_deref(),
        Some("unknown (only 40.0% measured)"),
        "{zero_idle_text}"
    );

    // CPU-only run suppresses GPU degraded warnings (`ANA-21`).
    let cpu_only_snap = stats_snapshot_of(
        None,
        None,
        Some(sampler_with_gpu_collector(
            CollectorCoverageScope::Unknown,
            1,
            0,
        )),
    );
    let mut cpu_only_out = Vec::new();
    write_stats_snapshot_with_context(
        &mut cpu_only_out,
        &StyleContext::plain(),
        &cpu_only_snap,
        &StatsTextContext {
            cpu_only_job: true,
            ..StatsTextContext::default()
        },
    )
    .expect("cpu-only stats");
    let cpu_only_text = String::from_utf8(cpu_only_out).expect("utf8");
    assert!(
        !cpu_only_text.contains("TELEMETRY DEGRADED"),
        "{cpu_only_text}"
    );
}

#[test]
fn events_text_renders_human_clock_relative_elapsed_delta_and_gates_offsets_on_verbose() {
    let report = hpc_compose::job::JobEventsReport {
        job_id: "205".into(),
        events_path: PathBuf::from(".hpc-compose/205/events.jsonl"),
        present: true,
        attempt: Some(0),
        latest_seq: 3,
        parsed_jsonl_lines: 3,
        truncated: false,
        skipped_jsonl_lines: 0,
        events: vec![
            hpc_compose::job::JobEvent {
                seq: 1,
                ts_unix: 1_797_521_168, // 2026-12-17T15:26:08Z
                attempt: 0,
                kind: "job.started".into(),
                service: None,
                log_offset: None,
                exit_code: None,
                signal: None,
                stop_reason: None,
                job_status: None,
                node: None,
                phase: None,
                track: None,
                phase_iteration: None,
                not_before_unix: None,
                trigger_type: None,
                elapsed_seconds: None,
                warn_after_seconds: None,
                min_seconds: None,
                request_id: None,
                restart_count: None,
                failure_restart_count: None,
                backoff_seconds: None,
                backoff_until_unix: None,
                is_resume: Some(false),
            },
            hpc_compose::job::JobEvent {
                seq: 2,
                ts_unix: 1_797_521_169,
                attempt: 0,
                kind: "service.started".into(),
                service: Some("vllm".into()),
                log_offset: Some(0),
                exit_code: None,
                signal: None,
                stop_reason: None,
                job_status: None,
                node: None,
                phase: None,
                track: None,
                phase_iteration: None,
                not_before_unix: None,
                trigger_type: None,
                elapsed_seconds: None,
                warn_after_seconds: None,
                min_seconds: None,
                request_id: None,
                restart_count: None,
                failure_restart_count: None,
                backoff_seconds: None,
                backoff_until_unix: None,
                is_resume: None,
            },
            hpc_compose::job::JobEvent {
                seq: 3,
                ts_unix: 1_797_521_226, // +0:58, 15:27:06Z, (+57s)
                attempt: 0,
                kind: "service.ready".into(),
                service: Some("vllm".into()),
                log_offset: Some(10_757),
                exit_code: None,
                signal: None,
                stop_reason: None,
                job_status: None,
                node: None,
                phase: None,
                track: None,
                phase_iteration: None,
                not_before_unix: None,
                trigger_type: None,
                elapsed_seconds: None,
                warn_after_seconds: None,
                min_seconds: None,
                request_id: None,
                restart_count: None,
                failure_restart_count: None,
                backoff_seconds: None,
                backoff_until_unix: None,
                is_resume: None,
            },
        ],
    };

    let mut plain_out = Vec::new();
    write_events_report(&mut plain_out, &StyleContext::plain(), &report, false)
        .expect("events plain");
    let plain = String::from_utf8(plain_out).expect("utf8");
    assert!(plain.contains("+0:58"), "{plain}");
    assert!(plain.contains("15:27:06Z"), "{plain}");
    assert!(plain.contains("(+57s)"), "{plain}");
    assert!(plain.contains("vllm ready"), "{plain}");
    assert!(!plain.contains("log_offset="), "{plain}");
    assert!(!plain.contains("ts=1797521226"), "{plain}");

    let mut verbose_out = Vec::new();
    write_events_report(&mut verbose_out, &StyleContext::plain(), &report, true)
        .expect("events verbose");
    let verbose = String::from_utf8(verbose_out).expect("utf8");
    assert!(verbose.contains("log_offset=10757"), "{verbose}");
    assert!(verbose.contains("ts=1797521226"), "{verbose}");
}

#[test]
fn watchdog_omits_disabled_and_renders_retrospective_terminal_cleanly() {
    let disabled = WatchdogSnapshot {
        enabled: false,
        action: hpc_compose::spec::WatchdogAction::Warn,
        status: WatchdogStatus::Ok,
        message: "disabled".into(),
        grace_period_seconds: 600,
        observations: Vec::new(),
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    };
    let mut out = Vec::new();
    write_watchdog_snapshot(&mut out, &StyleContext::plain(), &disabled).expect("disabled");
    assert!(out.is_empty(), "disabled watchdog must emit nothing");

    let retrospective = WatchdogSnapshot {
        enabled: true,
        action: hpc_compose::spec::WatchdogAction::Warn,
        status: WatchdogStatus::Ok,
        message: "did not run: job ended before the 10m grace period".into(),
        grace_period_seconds: 600,
        observations: Vec::new(),
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    };
    let mut retro_out = Vec::new();
    write_watchdog_snapshot(&mut retro_out, &StyleContext::plain(), &retrospective).expect("retro");
    let text = String::from_utf8(retro_out).expect("utf8");
    assert!(
        text.contains("did not run: job ended before the 10m grace period"),
        "{text}"
    );
    assert!(!text.contains("pending"), "{text}");
}

#[test]
fn requested_vs_used_gpu_memory_uses_fleet_peak_and_falls_back_to_per_gpu_capacity() {
    let four_gpu_host = hpc_compose::job::HostFacts {
        schema_version: 1,
        captured_at_unix: None,
        nodelist: Some("node-01".into()),
        node_count: Some(1),
        primary_node: Some("node-01".into()),
        kernel: None,
        arch: None,
        slurm_version: None,
        runtime_backend: None,
        runtime_version: None,
        gpus: (0..4)
            .map(|_| hpc_compose::job::HostGpuFact {
                vendor: Some("nvidia".into()),
                name: Some("NVIDIA A100-80GB".into()),
                driver_version: None,
                memory_total_mib: Some(81_920),
                mig_mode: None,
                mig_profile: None,
            })
            .collect(),
    };

    // Fleet peak (240 GiB) vs 4x80 GiB fleet total (320 GiB) = 75%.
    let mut fleet_snap = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "peak_gpu_memory_mib": 61_440,
            "peak_fleet_gpu_memory_mib": 245_760
        }))),
        None,
        None,
    );
    fleet_snap.host_facts = Some(four_gpu_host.clone());
    let fleet_text = stats_text(&fleet_snap, &StyleContext::plain());
    assert_eq!(
        kv_value(&fleet_text, "GPU memory").as_deref(),
        Some("240.0 of 320.0 GiB (75%)"),
        "{fleet_text}"
    );

    // Legacy summary without `peak_fleet_gpu_memory_mib` compares single-device
    // peak against single-GPU capacity and labels it `per GPU`.
    let mut legacy_snap = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "peak_gpu_memory_mib": 40_960
        }))),
        None,
        None,
    );
    legacy_snap.host_facts = Some(four_gpu_host);
    let legacy_text = stats_text(&legacy_snap, &StyleContext::plain());
    assert_eq!(
        kv_value(&legacy_text, "GPU memory").as_deref(),
        Some("40.0 of 80.0 GiB (50%, per GPU)"),
        "{legacy_text}"
    );
}

#[test]
fn telemetry_summary_csv_and_text_omit_no_gaps_when_uncovered_seconds_is_nonzero() {
    let gapped_complete = stats_snapshot_of(
        Some(run_summary_with(serde_json::json!({
            "observed_seconds": 300.0,
            "uncovered_seconds": 10.0,
            "coverage_ratio": 0.9677,
            "allocation_evidence": "complete"
        }))),
        None,
        None,
    );
    let text = stats_text(&gapped_complete, &StyleContext::plain());
    assert!(text.contains("; complete)"), "{text}");
    assert!(!text.contains("complete (no gaps)"), "{text}");

    let mut csv_buf = Vec::new();
    write_stats_snapshot_csv(&mut csv_buf, &gapped_complete).expect("csv");
    let csv = String::from_utf8(csv_buf).expect("utf8");
    assert!(csv.contains(",\"complete\"\n"), "{csv}");
    assert!(!csv.contains("complete (no gaps)"), "{csv}");
}

#[test]
fn sampler_telemetry_only_labels_after_work_ended_when_sample_reaches_work_end() {
    let sampler = SamplerSnapshot {
        interval_seconds: 5,
        collectors: Vec::new(),
        gpu: Some(hpc_compose::job::GpuSnapshot {
            sampled_at: "2026-12-10T10:05:00Z".into(),
            nodes: Vec::new(),
            gpus: Vec::new(),
            processes: Vec::new(),
        }),
        cpu: Some(hpc_compose::job::CpuSnapshot {
            sampled_at: "2026-12-10T10:05:00Z".into(),
            nodes: Vec::new(),
            summary: hpc_compose::job::CpuSummary {
                node_count: 1,
                mean_util_pct: Some(50.0),
                max_util_pct: Some(50.0),
                total_core_count: Some(8),
            },
        }),
        slurm: None,
    };

    // Sample predates teardown/work end (unobserved tail > 0): plain "Last sample".
    let mut early_summary = run_summary_with(serde_json::json!({
        "unobserved_tail_seconds": 300
    }));
    early_summary.unobserved_tail_known = true;
    let early_snap = stats_snapshot_of(Some(early_summary), None, Some(sampler.clone()));
    let early_text = stats_text(&early_snap, &StyleContext::plain());
    assert!(
        early_text.contains("Last sample 2026-12-10T10:05:00Z"),
        "{early_text}"
    );
    assert!(
        early_text.contains("Last CPU sample 2026-12-10T10:05:00Z"),
        "{early_text}"
    );
    assert!(
        !early_text.contains("(after the work ended)"),
        "{early_text}"
    );

    // Sample at/after work end (unobserved_tail_known && tail == 0): "(after the work ended)".
    let mut after_summary = run_summary_with(serde_json::json!({}));
    after_summary.unobserved_tail_known = true;
    after_summary.unobserved_tail_seconds = None;
    let after_snap = stats_snapshot_of(Some(after_summary), None, Some(sampler));
    let after_text = stats_text(&after_snap, &StyleContext::plain());
    assert!(
        after_text.contains("Last sample (after the work ended) 2026-12-10T10:05:00Z"),
        "{after_text}"
    );
    assert!(
        after_text.contains("Last CPU sample (after the work ended) 2026-12-10T10:05:00Z"),
        "{after_text}"
    );
}

#[test]
fn submit_next_commands_for_record_always_keeps_explicit_job_id_on_cancel_and_hint_context_respects_settings_file()
 {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_valid_compose(tmpdir.path(), cache.path());
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = submission_record(tmpdir.path(), &plan, "55443");
    hpc_compose::job::write_submission_record(&record).expect("persist latest");

    // Even when `record` is currently latest (so read hints omit `--job-id`),
    // destructive `cancel` MUST carry explicit `--job-id 55443`.
    let cmds = submit_next_commands_for_record(&record, false, "");
    assert!(cmds.contains(&"hpc-compose status".to_string()), "{cmds:?}");
    assert!(
        cmds.contains(&"hpc-compose logs --follow".to_string()),
        "{cmds:?}"
    );
    assert!(
        cmds.contains(&"hpc-compose cancel --job-id 55443".to_string()),
        "cancel must always include explicit --job-id: {cmds:?}"
    );

    // HintContext omits `-f` when no settings file exists in cwd and default
    // discovery matches `compose.yaml`, but keeps `-f` once `.hpc-compose/settings.toml` exists.
    let hint_ctx = HintContext::from_record(&record);
    let without_settings =
        hint_ctx.format_command_in_cwd("stats", Some("55443"), &[], tmpdir.path());
    assert_eq!(without_settings, "hpc-compose stats --job-id 55443");

    let settings_path = tmpdir.path().join(".hpc-compose/settings.toml");
    fs::create_dir_all(settings_path.parent().unwrap()).expect("settings dir");
    fs::write(&settings_path, "version = 1\n").expect("settings");
    let with_settings = hint_ctx.format_command_in_cwd("stats", Some("55443"), &[], tmpdir.path());
    assert_eq!(
        with_settings,
        "hpc-compose stats -f compose.yaml --job-id 55443"
    );
}

#[test]
fn exit_code_cell_only_marks_zero_and_sigterm_as_expected_during_teardown() {
    let make_row = |code: i32, stop_reason: Option<&str>| ServiceLogStatus {
        service_name: "server".into(),
        status: Some("stopped".into()),
        last_exit_code: Some(code),
        stop_reason: stop_reason.map(str::to_string),
        ..sample_service_status(PathBuf::from("server.log"))
    };

    assert_eq!(
        exit_code_cell_for_service(&make_row(0, Some("completed_trigger"))),
        Cell::plain("0")
    );
    assert_eq!(
        exit_code_cell_for_service(&make_row(143, Some("completed_trigger"))),
        Cell::muted("SIGTERM (expected)")
    );
    for crash_code in [1, 137, 139] {
        assert_eq!(
            exit_code_cell_for_service(&make_row(crash_code, Some("completed_trigger"))),
            Cell::danger(crash_code.to_string()),
            "crash/SIGKILL exit code {crash_code} must stay highlighted as danger, not expected"
        );
    }
}

#[test]
fn write_events_report_keeps_delta_columns_aligned_when_ansi_color_is_enabled() {
    let make_event = |seq: u64, ts_unix: u64, kind: &str| hpc_compose::job::JobEvent {
        seq,
        ts_unix,
        attempt: 0,
        kind: kind.into(),
        service: None,
        log_offset: None,
        exit_code: None,
        signal: None,
        stop_reason: None,
        job_status: None,
        node: None,
        phase: None,
        track: None,
        phase_iteration: None,
        not_before_unix: None,
        trigger_type: None,
        elapsed_seconds: None,
        warn_after_seconds: None,
        min_seconds: None,
        request_id: None,
        restart_count: None,
        failure_restart_count: None,
        backoff_seconds: None,
        backoff_until_unix: None,
        is_resume: None,
    };
    let report = hpc_compose::job::JobEventsReport {
        job_id: "701".into(),
        events_path: PathBuf::from(".hpc-compose/701/events.jsonl"),
        present: true,
        attempt: Some(0),
        latest_seq: 3,
        truncated: false,
        parsed_jsonl_lines: 3,
        skipped_jsonl_lines: 0,
        events: vec![
            make_event(1, 1_797_521_168, "job.started"),
            make_event(2, 1_797_521_173, "job.complete_on_triggered"),
            make_event(3, 1_797_521_295, "job.finished"),
        ],
    };
    let mut plain_buf = Vec::new();
    write_events_report(&mut plain_buf, &StyleContext::plain(), &report, false).expect("plain");
    let plain = String::from_utf8(plain_buf).expect("utf8");

    let mut color_buf = Vec::new();
    write_events_report(
        &mut color_buf,
        &StyleContext::for_test(true, true),
        &report,
        false,
    )
    .expect("color");
    let colored = String::from_utf8(color_buf).expect("utf8");
    let stripped = crate::insight::files::strip_ansi_sequences(&colored);
    assert_eq!(
        stripped, plain,
        "ANSI-styled event rows must align identically to plain rows:\n{stripped}"
    );
}

#[test]
fn status_verbose_shows_missing_log_paths_and_ended_jobs_say_none_found() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::Remote("docker://redis:7".into()),
            tmpdir.path().join("prepared.sqsh"),
            None,
        )],
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let make_snapshot = |state: &str, terminal: bool| StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: state.into(),
            source: SchedulerSource::Squeue,
            terminal,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: vec![ServiceLogStatus {
            service_name: "app".into(),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
            ..sample_service_status(tmpdir.path().join(".hpc-compose/12345/logs/app.log"))
        }],
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };

    let render = |snapshot: &StatusSnapshot, details: bool| {
        let mut buf = Vec::new();
        super::status::write_status_view(
            &mut buf,
            &StyleContext::plain(),
            snapshot,
            None,
            StatusView {
                archive: false,
                details,
                logs: true,
                cwd: Some(tmpdir.path()),
            },
        )
        .expect("write status");
        String::from_utf8(buf).expect("utf8")
    };

    let pending_default = render(&make_snapshot("PENDING", false), false);
    assert!(
        pending_default.contains("Logs:  none yet"),
        "{pending_default}"
    );

    let pending_verbose = render(&make_snapshot("PENDING", false), true);
    assert!(
        pending_verbose.contains("slurm-12345.out"),
        "{pending_verbose}"
    );
    assert!(pending_verbose.contains("app.log"), "{pending_verbose}");
    assert!(
        pending_verbose.contains("not created yet"),
        "{pending_verbose}"
    );

    let ended_default = render(&make_snapshot("COMPLETED", true), false);
    assert!(
        ended_default.contains("Logs:  none found"),
        "{ended_default}"
    );

    let ended_verbose = render(&make_snapshot("COMPLETED", true), true);
    assert!(ended_verbose.contains("slurm-12345.out"), "{ended_verbose}");
    assert!(ended_verbose.contains("not found"), "{ended_verbose}");
}

#[test]
fn remote_status_login_and_logout_cover_all_rendering_branches() {
    // Empty remote status
    let mut out = Vec::new();
    write_remote_status_output(
        &mut out,
        &contract::RemoteStatusOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            sessions: Vec::new(),
        },
    )
    .expect("empty status");
    assert_eq!(
        String::from_utf8(out).expect("utf8"),
        "No remote profiles configured.\n"
    );

    // Populated status covering bare host, reason != state, auth_required detail suppression,
    // absent socket, and next command.
    let status = contract::RemoteStatusOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        sessions: vec![
            contract::RemoteSessionStatusEntry {
                profile: None,
                login_host: "bare.hpc.example".to_string(),
                authenticated: false,
                session_state: "stale".to_string(),
                freshness: hpc_compose::job::FreshnessLevel::Offline,
                reason_kind: Some("socket_dead".to_string()),
                detail: Some("master exited".to_string()),
                socket_path: Some("/tmp/cm-absent".to_string()),
                socket_present: false,
                control_persist_seconds: None,
                socket_age_seconds: None,
                estimated_expires_in_seconds: None,
                next_command: Some("hpc-compose remote login".to_string()),
            },
            contract::RemoteSessionStatusEntry {
                profile: Some("prod".to_string()),
                login_host: "alice@prod".to_string(),
                authenticated: false,
                session_state: "auth_required".to_string(),
                freshness: hpc_compose::job::FreshnessLevel::Offline,
                reason_kind: Some("auth_required".to_string()),
                detail: Some("suppressed for auth_required".to_string()),
                socket_path: Some("/tmp/cm-present".to_string()),
                socket_present: true,
                control_persist_seconds: None,
                socket_age_seconds: None,
                estimated_expires_in_seconds: None,
                next_command: None,
            },
        ],
    };
    let mut out = Vec::new();
    write_remote_status_output(&mut out, &status).expect("status");
    let text = String::from_utf8(out).expect("utf8");
    assert!(
        text.contains("bare.hpc.example: stale (socket_dead)\n"),
        "{text}"
    );
    assert!(text.contains("  detail: master exited\n"), "{text}");
    assert!(
        text.contains("  socket: /tmp/cm-absent (absent)\n"),
        "{text}"
    );
    assert!(
        text.contains("  next: hpc-compose remote login\n"),
        "{text}"
    );
    assert!(
        text.contains("prod (alice@prod): auth_required\n"),
        "{text}"
    );
    assert!(!text.contains("suppressed for auth_required"), "{text}");
    assert!(
        text.contains("  socket: /tmp/cm-present (present)\n"),
        "{text}"
    );

    // Remote login: reused + socket + persist, and freshly opened without optional fields
    let mut login_reused = Vec::new();
    super::remote::write_remote_login_output(
        &mut login_reused,
        &contract::RemoteLoginOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            profile: Some("prod".to_string()),
            login_host: "alice@prod".to_string(),
            authenticated: true,
            reused_existing: true,
            stale_socket_removed: false,
            socket_path: Some("/tmp/cm-prod".to_string()),
            control_persist_seconds: Some(900),
        },
    )
    .expect("reused login");
    assert_eq!(
        String::from_utf8(login_reused).expect("utf8"),
        "Reused active ControlMaster session for alice@prod\n  socket: /tmp/cm-prod\n  control_persist: 900s\n"
    );

    let mut login_new = Vec::new();
    super::remote::write_remote_login_output(
        &mut login_new,
        &contract::RemoteLoginOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            profile: None,
            login_host: "alice@dev".to_string(),
            authenticated: true,
            reused_existing: false,
            stale_socket_removed: true,
            socket_path: None,
            control_persist_seconds: None,
        },
    )
    .expect("new login");
    assert_eq!(
        String::from_utf8(login_new).expect("utf8"),
        "Opened ControlMaster session for alice@dev\n"
    );

    // Remote logout: already_closed, closed, failed with detail, failed without detail
    let mut logout_out = Vec::new();
    write_remote_logout_output(
        &mut logout_out,
        &contract::RemoteLogoutOutput {
            schema_version: OUTPUT_SCHEMA_VERSION,
            sessions: vec![
                contract::RemoteLogoutEntry {
                    profile: Some("a".to_string()),
                    login_host: "host-a".to_string(),
                    closed: false,
                    already_closed: true,
                    socket_path: None,
                    detail: None,
                },
                contract::RemoteLogoutEntry {
                    profile: None,
                    login_host: "host-b".to_string(),
                    closed: true,
                    already_closed: false,
                    socket_path: Some("/tmp/b".to_string()),
                    detail: None,
                },
                contract::RemoteLogoutEntry {
                    profile: Some("c".to_string()),
                    login_host: "host-c".to_string(),
                    closed: false,
                    already_closed: false,
                    socket_path: None,
                    detail: Some("permission denied".to_string()),
                },
                contract::RemoteLogoutEntry {
                    profile: None,
                    login_host: "host-d".to_string(),
                    closed: false,
                    already_closed: false,
                    socket_path: None,
                    detail: None,
                },
            ],
        },
    )
    .expect("logout");
    let logout_text = String::from_utf8(logout_out).expect("utf8");
    assert_eq!(
        logout_text,
        "a (host-a): already closed\nhost-b: closed ControlMaster session\nc (host-c): failed to close (permission denied)\nhost-d: failed to close (unknown error)\n"
    );
}

#[test]
fn inspect_time_limit_warnings_and_allocation_summary_cover_all_branches() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut db = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    db.name = "db".into();
    db.slurm.time_limit = Some("00:10:00".into());

    let mut worker = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    worker.name = "worker".into();
    worker.slurm.time_limit = Some("01:00:00".into());
    worker.depends_on = vec![ServiceDependency {
        name: "db".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];
    worker.placement.mode = ServicePlacementMode::Distributed;
    worker.placement.nodes = 2;

    let mut helper_long = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    helper_long.name = "helper_long".into();
    helper_long.slurm.time_limit = Some("02:00:00".into());

    let mut helper_short = runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    helper_short.name = "helper_short".into();
    helper_short.slurm.time_limit = Some("00:05:00".into());

    let mut helper_invalid =
        runtime_service(ImageSource::Host, PathBuf::from("/usr/bin/env"), None);
    helper_invalid.name = "helper_invalid".into();
    helper_invalid.slurm.time_limit = Some("not-a-time".into());

    let plan = RuntimePlan {
        name: "time-warnings".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("00:30:00".into()),
            nodes: Some(2),
            ntasks: Some(4),
            gpus: Some(2),
            gpus_per_node: Some(1),
            gpus_per_task: Some(1),
            mem_per_gpu: Some("16G".into()),
            partition: Some("gpu".into()),
            account: Some("acct1".into()),
            submit_args: vec!["--cpus-per-task=1".into()],
            ..SlurmConfig::default()
        },
        ordered_services: vec![db, worker, helper_long, helper_short, helper_invalid],
    };
    let inspection = PlanInspection::new(&plan, &BTreeSet::new());
    let mut out = Vec::new();
    write_plan_inspect(&mut out, &StyleContext::plain(), &inspection, false).expect("inspect");
    let text = String::from_utf8(out).expect("utf8");
    assert!(
        text.contains(
            "service 'worker' advisory time_limit 01:00:00 exceeds allocation time 00:30:00"
        ),
        "{text}"
    );
    assert!(
        text.contains("dependency 'db' advisory time_limit 00:10:00 is shorter than dependent service 'worker' (01:00:00)"),
        "{text}"
    );
    assert!(
        text.contains("helper service 'helper_long' advisory time_limit 02:00:00 outlives distributed service 'worker' (01:00:00)"),
        "{text}"
    );
    assert!(
        text.contains("helper service 'helper_short' advisory time_limit 00:05:00 may exit before distributed service 'worker' (01:00:00)"),
        "{text}"
    );
    assert!(text.contains("2 nodes | 1 CPU | 4 tasks | 2 GPUs, 1 GPU/node, 1 GPU/task | 16G/GPU | 00:30:00 | partition: gpu | account: acct1"), "{text}");

    // Exercise unicode separator, gres suppressing total gpus, plural gpus_per_node/task,
    // ntasks_per_node fallback, submit_args `-c` (two-token) & `--mem-per-cpu` fallback.
    let mut plan2 = plan.clone();
    plan2.slurm = SlurmConfig {
        nodes: Some(1),
        ntasks: None,
        ntasks_per_node: Some(2),
        gpus: Some(1),
        gpus_per_node: Some(2),
        gpus_per_task: Some(2),
        gres: Some("gpu:a100:2".into()),
        mem: None,
        mem_per_gpu: None,
        submit_args: vec!["-c".into(), "4".into(), "--mem-per-cpu".into(), "8G".into()],
        ..SlurmConfig::default()
    };
    let summary_unicode = super::inspect::format_plan_allocation_summary(
        &plan2,
        &StyleContext::for_test(false, true),
    );
    assert_eq!(
        summary_unicode,
        "1 node · 4 CPUs · 2 tasks/node · 2 GPUs/node, 2 GPUs/task, gres gpu:a100:2 · 8G/CPU · partition: cluster default"
    );

    // Single task & single GPU without gres & inline --mem-per-cpu=4G
    let mut plan3 = plan;
    plan3.slurm = SlurmConfig {
        ntasks: Some(1),
        gpus: Some(1),
        submit_args: vec!["--mem-per-cpu=4G".into()],
        ..SlurmConfig::default()
    };
    let summary_plain =
        super::inspect::format_plan_allocation_summary(&plan3, &StyleContext::plain());
    assert_eq!(
        summary_plain,
        "1 node | 1 task | 1 GPU | 4G/CPU | partition: cluster default"
    );
}

#[test]
fn inspect_context_output_covers_full_and_minimal_fields_and_all_value_sources() {
    use hpc_compose::context::{ResolvedBinaries, ResolvedValue};

    let rv = |val: &str, source: ValueSource| ResolvedValue {
        value: val.to_string(),
        source,
    };
    let rvp = |val: &str, source: ValueSource| ResolvedValue {
        value: PathBuf::from(val),
        source,
    };
    let binaries = ResolvedBinaries {
        enroot: rv("enroot", ValueSource::Cli),
        apptainer: rv("apptainer", ValueSource::Profile),
        singularity: rv("singularity", ValueSource::Defaults),
        salloc: rv("salloc", ValueSource::Builtin),
        sbatch: rv("sbatch", ValueSource::Compose),
        srun: rv("srun", ValueSource::Builtin),
        scontrol: rv("scontrol", ValueSource::Builtin),
        sinfo: rv("sinfo", ValueSource::Builtin),
        squeue: rv("squeue", ValueSource::ProcessEnv),
        sacct: rv("sacct", ValueSource::Secret),
        sstat: rv("sstat", ValueSource::Builtin),
        scancel: rv("scancel", ValueSource::Builtin),
        ssh: rv("ssh", ValueSource::Builtin),
        rsync: rv("rsync", ValueSource::Builtin),
        ssh_keygen: rv("ssh-keygen", ValueSource::Builtin),
        cosign: rv("cosign", ValueSource::Builtin),
    };

    let full = super::spec::ContextOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        cwd: PathBuf::from("/work"),
        settings_path: Some(PathBuf::from("/work/.hpc-compose/settings.toml")),
        settings_base_dir: Some(PathBuf::from("/work/.hpc-compose")),
        selected_profile: Some("gpu".to_string()),
        login_host: Some("alice@login".to_string()),
        remote_dir: Some("/scratch/alice".to_string()),
        ssh_opts: vec!["-J".to_string(), "bastion".to_string()],
        cluster_profile: Some(PathBuf::from("/work/cluster.toml")),
        compose_file: rvp("/work/compose.yaml", ValueSource::Cli),
        compose_files: vec![
            PathBuf::from("/work/compose.yaml"),
            PathBuf::from("/work/compose.override.yaml"),
        ],
        binaries: binaries.clone(),
        interpolation_vars: BTreeMap::from([
            ("A_CLI".into(), "1".into()),
            ("B_PROF".into(), "2".into()),
            ("C_DEF".into(), "3".into()),
            ("D_COMP".into(), "4".into()),
            ("E_BUILT".into(), "5".into()),
            ("F_ENV".into(), "6".into()),
            ("G_SEC".into(), "<redacted>".into()),
        ]),
        interpolation_var_sources: BTreeMap::from([
            ("A_CLI".into(), ValueSource::Cli),
            ("B_PROF".into(), ValueSource::Profile),
            ("C_DEF".into(), ValueSource::Defaults),
            ("D_COMP".into(), ValueSource::Compose),
            ("E_BUILT".into(), ValueSource::Builtin),
            ("F_ENV".into(), ValueSource::ProcessEnv),
            ("G_SEC".into(), ValueSource::Secret),
        ]),
        compose_load_error: Some("syntax error on line 2".into()),
        runtime_paths: super::spec::ContextRuntimePaths {
            compose_dir: PathBuf::from("/work"),
            current_submit_dir: PathBuf::from("/work"),
            default_script_path: PathBuf::from("/work/compose.sbatch"),
            runtime_job_root_pattern: "/work/.hpc-compose/{job_id}".into(),
            cache_dir: Some(rvp("/scratch/cache", ValueSource::Compose)),
            enroot_temp_dir: rvp("/scratch/tmp", ValueSource::ProcessEnv),
            resume_dir: Some(rvp("/scratch/resume", ValueSource::Compose)),
            artifact_export_dir: Some(rv("/scratch/artifacts", ValueSource::Compose)),
            metadata_root: rvp("/work/.hpc-compose", ValueSource::Builtin),
            jobs_dir: rvp("/work/.hpc-compose/jobs", ValueSource::Builtin),
        },
    };
    let mut out = Vec::new();
    super::inspect::write_context_output(&mut out, &StyleContext::plain(), &full)
        .expect("full context");
    let text = String::from_utf8(out).expect("utf8");
    for needle in [
        "settings base dir",
        "alice@login  (profile gpu)",
        "remote dir",
        "cluster profile",
        "compose files",
        "load error",
        "syntax error on line 2",
        "resume dir",
        "artifact export",
        "(cli)",
        "(profile)",
        "(defaults)",
        "(compose)",
        "(builtin)",
        "(env)",
        "(secret)",
    ] {
        assert!(text.contains(needle), "missing {needle:?} in:\n{text}");
    }

    // Minimal context: no settings, no profile, bare login_host, no cache_dir, empty vars
    let mut minimal = full;
    minimal.settings_path = None;
    minimal.settings_base_dir = None;
    minimal.selected_profile = None;
    minimal.login_host = Some("bare-login".into());
    minimal.remote_dir = None;
    minimal.cluster_profile = None;
    minimal.compose_files.clear();
    minimal.compose_load_error = None;
    minimal.runtime_paths.cache_dir = None;
    minimal.runtime_paths.resume_dir = None;
    minimal.runtime_paths.artifact_export_dir = None;
    minimal.interpolation_vars.clear();
    minimal.interpolation_var_sources.clear();

    let mut min_out = Vec::new();
    super::inspect::write_context_output(&mut min_out, &StyleContext::plain(), &minimal)
        .expect("minimal context");
    let min_text = String::from_utf8(min_out).expect("utf8");
    assert!(min_text.contains("none (builtin defaults)"), "{min_text}");
    assert!(min_text.contains("bare-login"), "{min_text}");
    assert!(min_text.contains("unavailable"), "{min_text}");
    assert!(
        min_text.contains("Interpolation vars:\n  none\n"),
        "{min_text}"
    );

    // Also login_host: None
    minimal.login_host = None;
    let mut no_host_out = Vec::new();
    super::inspect::write_context_output(&mut no_host_out, &StyleContext::plain(), &minimal)
        .expect("no-host context");
    let no_host_text = String::from_utf8(no_host_out).expect("utf8");
    assert!(no_host_text.contains("login host"), "{no_host_text}");
}

#[test]
fn inspect_graph_tree_spaced_report_vars_and_verbose_cover_all_branches() {
    use hpc_compose::planner::{Plan, PlannedService};
    use hpc_compose::spec::SpecDuration;

    // Diagnostic report spacing is built directly into render_report_with_style.
    let mut spaced_report = hpc_compose::diagnostics::Report::default();
    spaced_report
        .items
        .push(hpc_compose::diagnostics::Item::error("x", "fix"));
    spaced_report
        .items
        .push(hpc_compose::diagnostics::Item::warn("w", "fix"));
    spaced_report
        .items
        .push(hpc_compose::diagnostics::Item::contextual("e", "fix"));
    spaced_report
        .items
        .push(hpc_compose::diagnostics::Item::ok("p"));
    spaced_report.limitations.push("l".to_string());
    let spaced = super::diagnostics::render_report_with_style(
        "Preflight",
        &spaced_report,
        true,
        &StyleContext::for_test(true, false),
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mBlockers:\u{1b}[0m"),
        "{spaced:?}"
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mExpected on this node:\u{1b}[0m"),
        "{spaced:?}"
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mPassed checks:\u{1b}[0m"),
        "{spaced:?}"
    );
    assert!(
        spaced.contains("\n\n\u{1b}[1mLimitations:\u{1b}[0m"),
        "{spaced:?}"
    );

    // Dependency graph with all 4 ReadinessSpec variants + None + empty graph
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let make_planned =
        |name: &str, readiness: Option<ReadinessSpec>, deps: Vec<&str>| PlannedService {
            read_only: false,
            name: name.into(),
            image: ImageSource::Host,
            execution: ExecutionSpec::Shell("echo ok".into()),
            environment: Vec::new(),
            volumes: vec!["/a:/b".into()],
            working_dir: None,
            wrap: None,
            depends_on: deps
                .into_iter()
                .map(|d| ServiceDependency {
                    name: d.into(),
                    condition: DependencyCondition::ServiceHealthy,
                    implicit: false,
                })
                .collect(),
            readiness,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
        };
    let plan = Plan {
        name: "graph-demo".into(),
        spec_path: tmpdir.path().join("compose.yaml"),
        project_dir: tmpdir.path().to_path_buf(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![
            make_planned(
                "s_sleep",
                Some(ReadinessSpec::Sleep {
                    duration: SpecDuration(2),
                }),
                vec![],
            ),
            make_planned(
                "s_tcp",
                Some(ReadinessSpec::Tcp {
                    host: None,
                    port: 5432,
                    timeout: None,
                }),
                vec!["s_sleep"],
            ),
            make_planned(
                "s_log",
                Some(ReadinessSpec::Log {
                    pattern: "READY".into(),
                    timeout: Some(SpecDuration(30)),
                }),
                vec!["s_sleep"],
            ),
            make_planned(
                "s_http",
                Some(ReadinessSpec::Http {
                    url: "http://127.0.0.1:8000/health".into(),
                    status_code: 200,
                    timeout: Some(SpecDuration(15)),
                }),
                vec!["s_tcp"],
            ),
            make_planned("s_root2", None, vec![]),
        ],
    };
    let graph = build_dependency_graph(&plan);
    let mut text_buf = Vec::new();
    super::inspect::write_dependency_graph_text(&mut text_buf, &graph).expect("graph text");
    let graph_text = String::from_utf8(text_buf).expect("utf8");
    for needle in [
        "readiness=sleep",
        "readiness=tcp",
        "readiness=log",
        "readiness=http",
        "readiness=none",
        "s_sleep -> s_tcp",
    ] {
        assert!(
            graph_text.contains(needle),
            "missing {needle} in:\n{graph_text}"
        );
    }
    let mut dot_buf = Vec::new();
    super::inspect::write_dependency_graph_dot(&mut dot_buf, &graph).expect("graph dot");
    let dot_text = String::from_utf8(dot_buf).expect("utf8");
    assert!(
        dot_text.contains("digraph hpc_compose_dependencies"),
        "{dot_text}"
    );
    assert!(dot_text.contains("\"s_sleep\" -> \"s_tcp\""), "{dot_text}");

    // Empty graph branches
    let empty_graph = DependencyGraphOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        nodes: Vec::new(),
        edges: Vec::new(),
        roots: Vec::new(),
        leaves: Vec::new(),
    };
    let mut empty_buf = Vec::new();
    super::inspect::write_dependency_graph_text(&mut empty_buf, &empty_graph).expect("empty graph");
    let empty_text = String::from_utf8(empty_buf).expect("utf8");
    assert!(
        empty_text.contains("  roots: none\n  leaves: none\n"),
        "{empty_text}"
    );
    assert!(empty_text.contains("edges:\n  none\n"), "{empty_text}");

    // Tree with multiple roots, nested children, HostRuntime, LocalSqsh present/missing, and unknown
    let local_sqsh = tmpdir.path().join("present.sqsh");
    fs::write(&local_sqsh, b"sqsh").expect("write sqsh");
    let missing_sif = tmpdir.path().join("missing.sif");
    let mut rt_sleep = runtime_service(
        ImageSource::LocalSqsh(local_sqsh.clone()),
        local_sqsh.clone(),
        None,
    );
    rt_sleep.name = "s_sleep".into();
    let mut rt_tcp = runtime_service(
        ImageSource::LocalSif(missing_sif.clone()),
        missing_sif.clone(),
        None,
    );
    rt_tcp.name = "s_tcp".into();
    let mut rt_log = runtime_service(ImageSource::Host, PathBuf::new(), None);
    rt_log.name = "s_log".into();
    let mut rt_http = runtime_service(
        ImageSource::Remote("docker://python:3.12".into()),
        tmpdir.path().join("prep.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["pip install x".into()],
            env: Vec::new(),
            mounts: vec!["/a:/b".into()],
            root: false,
            force_rebuild: true,
        }),
    );
    rt_http.name = "s_http".into();
    // Omit s_root2 from runtime_plan so write_tree_node hits `None => "unknown"`
    let rt_plan = RuntimePlan {
        name: "tree-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![rt_sleep, rt_tcp, rt_log, rt_http],
    };
    let inspection = PlanInspection::new(&rt_plan, &BTreeSet::new());
    let mut tree_buf = Vec::new();
    write_plan_inspect_tree(&mut tree_buf, &StyleContext::plain(), &plan, &inspection)
        .expect("tree");
    let tree_text = String::from_utf8(tree_buf).expect("utf8");
    assert!(tree_text.contains("s_root2 unknown"), "{tree_text}");
    assert!(tree_text.contains("mounts: 1"), "{tree_text}");
    assert!(
        tree_text.contains("readiness: tcp 127.0.0.1:5432"),
        "{tree_text}"
    );

    // Verbose inspect exercising all 6 reuse_policy_label arms & format_command_block & mpi
    let mut rt_prep_reuse = runtime_service(
        ImageSource::Remote("docker://alpine:3".into()),
        tmpdir.path().join("prep-reuse.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["apk add curl".into()],
            env: Vec::new(),
            mounts: Vec::new(),
            root: false,
            force_rebuild: false,
        }),
    );
    rt_prep_reuse.name = "s_prep_reuse".into();
    let mut rt_remote = runtime_service(
        ImageSource::Remote("docker://alpine:3".into()),
        tmpdir.path().join("base.sqsh"),
        None,
    );
    rt_remote.name = "s_remote".into();
    rt_remote.slurm.mpi = Some(hpc_compose::spec::MpiConfig {
        mpi_type: hpc_compose::spec::MpiType::new("pmix").expect("mpi type"),
        profile: Some(hpc_compose::spec::MpiProfile::Openmpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let mut verbose_plan = plan;
    verbose_plan.ordered_services = vec![
        make_planned("s_sleep", None, vec![]),
        make_planned("s_tcp", None, vec![]),
        make_planned("s_log", None, vec![]),
        make_planned("s_http", None, vec![]),
        make_planned("s_prep_reuse", None, vec![]),
        make_planned("s_remote", None, vec!["s_sleep"]),
    ];
    let mut verbose_rt = rt_plan;
    verbose_rt.ordered_services.push(rt_prep_reuse);
    verbose_rt.ordered_services.push(rt_remote);
    let verbose_inspection = PlanInspection::new(&verbose_rt, &BTreeSet::new());
    let mut verbose_buf = Vec::new();
    write_plan_inspect_verbose(
        &mut verbose_buf,
        &StyleContext::plain(),
        &verbose_plan,
        &verbose_inspection,
        None,
    )
    .expect("verbose inspect");
    let verbose_text = String::from_utf8(verbose_buf).expect("utf8");
    for needle in [
        "uses local .sqsh directly",
        "uses local .sif directly",
        "host runtime",
        "rebuild on prepare because prepare.mounts are present",
        "reuse prepared image when the cached artifact is committed",
        "reuse imported base image when the cached artifact is committed",
        "mpi profile",
        "mpi implementation",
    ] {
        assert!(
            verbose_text.contains(needle),
            "missing {needle:?} in:\n{verbose_text}"
        );
    }

    // Interpolation vars: empty + all 7 ValueSource labels + missing
    let mut empty_vars = Vec::new();
    write_interpolation_vars(
        &mut empty_vars,
        &StyleContext::plain(),
        &BTreeMap::new(),
        &BTreeMap::new(),
    )
    .expect("empty vars");
    assert!(
        String::from_utf8(empty_vars)
            .expect("utf8")
            .contains("no interpolation variables")
    );
    let all_sources = BTreeMap::from([
        ("V1".into(), ValueSource::Cli),
        ("V2".into(), ValueSource::Profile),
        ("V3".into(), ValueSource::Defaults),
        ("V4".into(), ValueSource::Compose),
        ("V5".into(), ValueSource::Builtin),
        ("V6".into(), ValueSource::ProcessEnv),
        ("V7".into(), ValueSource::Secret),
    ]);
    let all_vars = BTreeMap::from([
        ("V1".into(), "1".into()),
        ("V2".into(), "2".into()),
        ("V3".into(), "3".into()),
        ("V4".into(), "4".into()),
        ("V5".into(), "5".into()),
        ("V6".into(), "6".into()),
        ("V7".into(), "<redacted>".into()),
        ("V8".into(), "<missing>".into()),
    ]);
    let mut vars_out = Vec::new();
    write_interpolation_vars(
        &mut vars_out,
        &StyleContext::plain(),
        &all_vars,
        &all_sources,
    )
    .expect("all vars");
    let vars_text = String::from_utf8(vars_out).expect("utf8");
    for label in [
        "cli flag",
        "settings profile",
        "settings defaults",
        "compose .env",
        "built-in default",
        "environment",
        "secret",
        "unknown",
    ] {
        assert!(
            vars_text.contains(label),
            "missing {label:?} in:\n{vars_text}"
        );
    }
}

#[test]
fn status_events_report_covers_every_event_kind_and_flag() {
    use hpc_compose::job::{JobEvent, JobEventsReport};

    let base_event = |seq: u64, ts_unix: u64, kind: &str| JobEvent {
        seq,
        ts_unix,
        attempt: 1,
        kind: kind.to_string(),
        service: None,
        log_offset: None,
        exit_code: None,
        signal: None,
        stop_reason: None,
        job_status: None,
        node: None,
        phase: None,
        track: None,
        phase_iteration: None,
        not_before_unix: None,
        trigger_type: None,
        elapsed_seconds: None,
        warn_after_seconds: None,
        min_seconds: None,
        request_id: None,
        restart_count: None,
        failure_restart_count: None,
        backoff_seconds: None,
        backoff_until_unix: None,
        is_resume: None,
    };

    // Not present branch
    let mut out = Vec::new();
    write_events_report(
        &mut out,
        &StyleContext::plain(),
        &JobEventsReport {
            job_id: "900".into(),
            events_path: PathBuf::from("/tmp/events.jsonl"),
            present: false,
            attempt: None,
            latest_seq: 0,
            parsed_jsonl_lines: 0,
            skipped_jsonl_lines: 0,
            truncated: false,
            events: Vec::new(),
        },
        false,
    )
    .expect("absent");
    assert!(
        String::from_utf8(out)
            .expect("utf8")
            .contains("events.jsonl not present")
    );

    // Empty events branch
    let mut out = Vec::new();
    write_events_report(
        &mut out,
        &StyleContext::plain(),
        &JobEventsReport {
            job_id: "900".into(),
            events_path: PathBuf::from("/tmp/events.jsonl"),
            present: true,
            attempt: None,
            latest_seq: 5,
            parsed_jsonl_lines: 5,
            skipped_jsonl_lines: 0,
            truncated: false,
            events: Vec::new(),
        },
        false,
    )
    .expect("empty");
    assert!(
        String::from_utf8(out)
            .expect("utf8")
            .contains("no matching events; latest_seq=5")
    );

    // Single event exercises delta_w == 0 path
    let mut single_out = Vec::new();
    write_events_report(
        &mut single_out,
        &StyleContext::plain(),
        &JobEventsReport {
            job_id: "900".into(),
            events_path: PathBuf::from("/tmp/events.jsonl"),
            present: true,
            attempt: Some(0),
            latest_seq: 1,
            parsed_jsonl_lines: 1,
            skipped_jsonl_lines: 0,
            truncated: false,
            events: vec![base_event(1, 1_700_000_000, "job.started")],
        },
        false,
    )
    .expect("single");
    assert!(
        String::from_utf8(single_out)
            .expect("utf8")
            .contains("job started")
    );

    // Table covering every single event kind with & without optional fields + node + >=1h elapsed
    let t0 = 1_700_000_000u64;
    let cases: Vec<(JobEvent, &str)> = vec![
        (base_event(1, t0, "job.started"), "job started"),
        (base_event(2, t0 + 1, "job.requeued"), "job requeued"),
        (
            base_event(3, t0 + 2, "job.graceful_stop_requested"),
            "graceful stop requested",
        ),
        (
            JobEvent {
                service: Some("client".into()),
                ..base_event(4, t0 + 3, "job.complete_on_triggered")
            },
            "complete_on triggered by client",
        ),
        (
            base_event(5, t0 + 4, "job.complete_on_triggered"),
            "complete_on triggered",
        ),
        (
            JobEvent {
                signal: Some("SIGTERM".into()),
                ..base_event(6, t0 + 5, "job.signal_received")
            },
            "signal SIGTERM received",
        ),
        (
            base_event(7, t0 + 6, "job.signal_received"),
            "signal received",
        ),
        (
            JobEvent {
                signal: Some("SIGINT".into()),
                ..base_event(8, t0 + 7, "job.signal_forwarded")
            },
            "signal SIGINT forwarded",
        ),
        (
            base_event(9, t0 + 8, "job.signal_forwarded"),
            "signal forwarded",
        ),
        (
            base_event(10, t0 + 9, "job.stage_out_failed"),
            "stage-out failed",
        ),
        (
            JobEvent {
                job_status: Some("FAILED".into()),
                exit_code: Some(1),
                ..base_event(11, t0 + 10, "job.finished")
            },
            "job finished FAILED (exit 1)",
        ),
        (base_event(12, t0 + 11, "job.finished"), "job finished"),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(13, t0 + 12, "service.started")
            },
            "api started",
        ),
        (
            base_event(14, t0 + 13, "service.started"),
            "service started",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(15, t0 + 14, "service.ready")
            },
            "api ready",
        ),
        (base_event(16, t0 + 15, "service.ready"), "service ready"),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(17, t0 + 16, "service.readiness_failed")
            },
            "api readiness failed",
        ),
        (
            base_event(18, t0 + 17, "service.readiness_failed"),
            "service readiness failed",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(19, t0 + 18, "service.restart_requested")
            },
            "api restart requested",
        ),
        (
            base_event(20, t0 + 19, "service.restart_requested"),
            "service restart requested",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                backoff_seconds: Some(15),
                ..base_event(21, t0 + 20, "service.backoff")
            },
            "api backoff (15s)",
        ),
        (
            base_event(22, t0 + 21, "service.backoff"),
            "service backoff",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                ..base_event(23, t0 + 22, "service.restarted")
            },
            "api restarted",
        ),
        (
            base_event(24, t0 + 23, "service.restarted"),
            "service restarted",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                exit_code: Some(143),
                stop_reason: Some("graceful_stop".into()),
                ..base_event(25, t0 + 24, "service.exited")
            },
            "api exited (exit 143, graceful_stop)",
        ),
        (base_event(26, t0 + 25, "service.exited"), "service exited"),
        (
            JobEvent {
                phase: Some("train".into()),
                track: Some("aux".into()),
                ..base_event(27, t0 + 26, "phase.entered")
            },
            "phase train started [aux]",
        ),
        (
            JobEvent {
                track: Some("main".into()),
                ..base_event(28, t0 + 27, "phase.entered")
            },
            "phase started",
        ),
        (
            JobEvent {
                phase: Some("train".into()),
                elapsed_seconds: Some(42),
                ..base_event(29, t0 + 28, "phase.exited")
            },
            "phase train ended (42s)",
        ),
        (base_event(30, t0 + 29, "phase.exited"), "phase ended"),
        (
            JobEvent {
                phase: Some("train".into()),
                elapsed_seconds: Some(120),
                ..base_event(31, t0 + 30, "phase.overrun")
            },
            "phase train overrun (2m)",
        ),
        (base_event(32, t0 + 31, "phase.overrun"), "phase overrun"),
        (
            JobEvent {
                phase: Some("warmup".into()),
                elapsed_seconds: Some(3),
                ..base_event(33, t0 + 32, "phase.too_short")
            },
            "phase warmup too short (3s)",
        ),
        (
            base_event(34, t0 + 33, "phase.too_short"),
            "phase too short",
        ),
        (
            JobEvent {
                service: Some("api".into()),
                phase: Some("eval".into()),
                node: Some("gpu-01".into()),
                log_offset: Some(1024),
                ..base_event(35, t0 + 3_723, "custom.event")
            },
            "custom.event api eval on gpu-01",
        ),
    ];

    let report = JobEventsReport {
        job_id: "900".into(),
        events_path: PathBuf::from("/tmp/events.jsonl"),
        present: true,
        attempt: Some(1),
        latest_seq: 99,
        parsed_jsonl_lines: cases.len(),
        skipped_jsonl_lines: 2,
        truncated: true,
        events: cases.iter().map(|(ev, _)| ev.clone()).collect(),
    };
    let mut full_out = Vec::new();
    write_events_report(&mut full_out, &StyleContext::plain(), &report, true).expect("events");
    let full_text = String::from_utf8(full_out).expect("utf8");
    for (_, expected) in &cases {
        assert!(
            full_text.contains(expected),
            "missing {expected:?} in:\n{full_text}"
        );
    }
    assert!(
        full_text.contains("+1:02:03"),
        "expected >=1h elapsed:\n{full_text}"
    );
    assert!(full_text.contains("log_offset=1024"), "{full_text}");
    assert!(
        full_text.contains("(output truncated; latest_seq=99)"),
        "{full_text}"
    );
    assert!(
        full_text.contains("skipped 2 malformed line(s)"),
        "{full_text}"
    );
}

#[test]
fn status_reports_array_artifacts_watchdog_ps_verification_coverage_and_cells() {
    use hpc_compose::job::{
        ArrayStatusSnapshot, ArrayTaskStatus, BundleExportReport, WatchdogClassification,
        WatchdogObservation, WatchdogResource,
    };

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let plan = RuntimePlan {
        name: "status-all".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(ImageSource::Host, PathBuf::new(), None)],
    };
    let record = submission_record(tmpdir.path(), &plan, "4242");

    // write_artifact_export_report with all optional fields & bundles
    let export_report = ArtifactExportReport {
        record: record.clone(),
        manifest_path: tmpdir.path().join("manifest.json"),
        payload_dir: tmpdir.path().join("payload"),
        export_dir: tmpdir.path().join("export"),
        manifest: ArtifactManifest {
            schema_version: 1,
            job_id: "4242".into(),
            collect_policy: "on_success".into(),
            collected_at: "2026-01-01T00:00:00Z".into(),
            job_outcome: "completed".into(),
            attempt: Some(2),
            is_resume: Some(true),
            resume_dir: Some(tmpdir.path().join("prev")),
            declared_source_patterns: vec!["out/**".into()],
            matched_source_paths: vec!["out/a.txt".into()],
            copied_relative_paths: vec!["out/a.txt".into()],
            bundles: BTreeMap::new(),
            file_digests: BTreeMap::new(),
            warnings: Vec::new(),
        },
        selected_bundles: vec!["model".into(), "logs".into()],
        bundles: vec![
            BundleExportReport {
                name: "model".into(),
                export_dir: tmpdir.path().join("export/model"),
                provenance_path: tmpdir.path().join("export/model/prov.json"),
                checksum_path: tmpdir.path().join("export/model/SHA256SUMS"),
                tarball_path: Some(tmpdir.path().join("export/model.tar.gz")),
                tarball_sha256: Some("abc".into()),
                exported_paths: vec![tmpdir.path().join("export/model/w.bin")],
                files: Vec::new(),
                warnings: vec!["large file".into()],
                signature_path: None,
                signer_fingerprint: None,
            },
            BundleExportReport {
                name: "logs".into(),
                export_dir: tmpdir.path().join("export/logs"),
                provenance_path: tmpdir.path().join("export/logs/prov.json"),
                checksum_path: tmpdir.path().join("export/logs/SHA256SUMS"),
                tarball_path: None,
                tarball_sha256: None,
                exported_paths: Vec::new(),
                files: Vec::new(),
                warnings: Vec::new(),
                signature_path: None,
                signer_fingerprint: None,
            },
        ],
        exported_paths: vec![tmpdir.path().join("export/model/w.bin")],
        tarball_paths: vec![tmpdir.path().join("export/model.tar.gz")],
        warnings: vec!["top-level note".into()],
    };
    let mut art_out = Vec::new();
    write_artifact_export_report(&mut art_out, &export_report).expect("artifact report");
    let art_text = String::from_utf8(art_out).expect("utf8");
    for needle in [
        "attempt: 2",
        "is resume: yes",
        "resume dir:",
        "selected bundles: model,logs",
        "warning: top-level note",
        "tarball=",
        "bundle warning 'model': large file",
        "exported:",
    ] {
        assert!(
            art_text.contains(needle),
            "missing {needle:?} in:\n{art_text}"
        );
    }

    // write_array_status: empty tasks & populated tasks with filtered_task_id, reason, rerun_array
    let empty_array = ArrayStatusSnapshot {
        available: true,
        reason: Some("partial query".into()),
        parent_job_id: "4242".into(),
        filtered_task_id: Some(3),
        tasks: Vec::new(),
        state_counts: BTreeMap::new(),
        rerun_array: Some("1,3".into()),
    };
    let mut arr_empty_out = Vec::new();
    write_array_status(&mut arr_empty_out, &StyleContext::plain(), &empty_array)
        .expect("empty array");
    let arr_empty_text = String::from_utf8(arr_empty_out).expect("utf8");
    assert!(arr_empty_text.contains("4242 (task 3)"), "{arr_empty_text}");
    assert!(arr_empty_text.contains("partial query"), "{arr_empty_text}");
    assert!(
        arr_empty_text.contains("slurm.array: \"1,3\""),
        "{arr_empty_text}"
    );
    assert!(
        arr_empty_text.contains("no array tasks reported"),
        "{arr_empty_text}"
    );

    let populated_array = ArrayStatusSnapshot {
        available: true,
        reason: None,
        parent_job_id: "4242".into(),
        filtered_task_id: None,
        tasks: vec![
            ArrayTaskStatus {
                task_id: Some(0),
                job_id_raw: "4242_0".into(),
                state: "COMPLETED".into(),
                exit_code: Some("0:0".into()),
                elapsed_seconds: Some(12),
                elapsed: Some("00:00:12".into()),
                reason: None,
                source: SchedulerSource::Sacct,
            },
            ArrayTaskStatus {
                task_id: None,
                job_id_raw: "4242_[1-2]".into(),
                state: "PENDING".into(),
                exit_code: None,
                elapsed_seconds: None,
                elapsed: None,
                reason: Some("Resources".into()),
                source: SchedulerSource::Squeue,
            },
        ],
        state_counts: BTreeMap::from([("COMPLETED".into(), 1), ("PENDING".into(), 1)]),
        rerun_array: None,
    };
    let mut arr_out = Vec::new();
    write_array_status(&mut arr_out, &StyleContext::plain(), &populated_array).expect("array");
    let arr_text = String::from_utf8(arr_out).expect("utf8");
    assert!(arr_text.contains("4242_[1-2]"), "{arr_text}");
    assert!(arr_text.contains("Resources"), "{arr_text}");

    // write_watchdog_snapshot: empty-warning, empty-ok, populated warning/ok/pending + Cancel
    let mut wd_warn_empty = Vec::new();
    write_watchdog_snapshot(
        &mut wd_warn_empty,
        &StyleContext::plain(),
        &WatchdogSnapshot {
            enabled: true,
            action: hpc_compose::spec::WatchdogAction::Warn,
            status: WatchdogStatus::Warning,
            message: "GPU idle for 10m".into(),
            grace_period_seconds: 120,
            observations: Vec::new(),
            telemetry_coverage: Vec::new(),
            confidence_notes: Vec::new(),
        },
    )
    .expect("wd warn empty");
    assert!(
        String::from_utf8(wd_warn_empty)
            .expect("utf8")
            .contains("GPU idle for 10m")
    );

    for (status, action, expected_status, expected_action) in [
        (
            WatchdogStatus::Warning,
            hpc_compose::spec::WatchdogAction::Cancel,
            "warning",
            "action=cancel",
        ),
        (
            WatchdogStatus::Ok,
            hpc_compose::spec::WatchdogAction::Warn,
            "ok",
            "action=warn",
        ),
        (
            WatchdogStatus::Pending,
            hpc_compose::spec::WatchdogAction::Warn,
            "pending",
            "action=warn",
        ),
    ] {
        let mut wd_out = Vec::new();
        write_watchdog_snapshot(
            &mut wd_out,
            &StyleContext::plain(),
            &WatchdogSnapshot {
                enabled: true,
                action,
                status,
                message: "obs msg".into(),
                grace_period_seconds: 60,
                observations: vec![WatchdogObservation {
                    resource: WatchdogResource::Gpu,
                    status,
                    classification: WatchdogClassification::Idle,
                    window_seconds: 300,
                    observed_seconds: 180,
                    sample_count: 6,
                    mean_compute_pct: Some(1.5),
                    max_compute_pct: None,
                    memory_resident_pct: Some(80.0),
                    memory_signal: None,
                    message: "gpu stayed idle".into(),
                }],
                telemetry_coverage: Vec::new(),
                confidence_notes: Vec::new(),
            },
        )
        .expect("wd obs");
        let wd_text = String::from_utf8(wd_out).expect("utf8");
        assert!(wd_text.contains(expected_status), "{wd_text}");
        assert!(wd_text.contains(expected_action), "{wd_text}");
        assert!(wd_text.contains("mean_compute=1.5%"), "{wd_text}");
        assert!(wd_text.contains("gpu stayed idle"), "{wd_text}");
    }

    // write_telemetry_coverage_warnings deduplicates across groups
    let degraded = CollectorCoverageSummary {
        collector: "gpu".into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            observed_nodes: 1,
            expected_nodes: 2,
            degraded: true,
            currently_degraded: Some(true),
            degraded_ticks: Some(1),
            reason: Some("second node missing".into()),
        },
    };
    let mut cov_out = Vec::new();
    super::status::write_telemetry_coverage_warnings(
        &mut cov_out,
        &StyleContext::plain(),
        &[
            std::slice::from_ref(&degraded),
            std::slice::from_ref(&degraded),
        ],
    )
    .expect("coverage");
    let cov_text = String::from_utf8(cov_out).expect("utf8");
    assert_eq!(
        cov_text.matches("TELEMETRY DEGRADED").count(),
        1,
        "{cov_text}"
    );

    // write_ps_snapshot: empty services with pending_reason & diagnosis_context, plus verbose populated
    let mut ps_empty = Vec::new();
    write_ps_snapshot(
        &mut ps_empty,
        &StyleContext::plain(),
        &PsSnapshot {
            record: record.clone(),
            scheduler: SchedulerStatus {
                state: "PENDING".into(),
                source: SchedulerSource::Squeue,
                terminal: false,
                failed: false,
                detail: None,
            },
            queue_diagnostics: Some(QueueDiagnostics {
                pending_reason: Some("Resources".into()),
                eligible_time: None,
                start_time: None,
            }),
            log_dir: tmpdir.path().join("logs"),
            services: Vec::new(),
            attempt: Some(1),
            is_resume: None,
            resume_dir: None,
            phase_strip: None,
            job_started_at_unix: None,
        },
        false,
        Some(DiagnosisContext::Live("")),
    )
    .expect("ps empty");
    let ps_empty_text = String::from_utf8(ps_empty).expect("utf8");
    assert!(ps_empty_text.contains("attempt 1"), "{ps_empty_text}");
    assert!(ps_empty_text.contains("pending reason"), "{ps_empty_text}");
    assert!(
        ps_empty_text.contains("no service state recorded yet"),
        "{ps_empty_text}"
    );

    let mut svc_row = sample_service_status(tmpdir.path().join("logs/app.log"));
    svc_row.service_name = "app".into();
    svc_row.stop_reason = Some("completed_trigger".into());
    svc_row.restart_count = Some(4);
    svc_row.max_restarts = Some(3);
    svc_row.last_exit_code = Some(137);
    svc_row.readiness_configured = Some(true);
    svc_row.healthy = None;

    let mut svc_graceful = sample_service_status(tmpdir.path().join("logs/b.log"));
    svc_graceful.service_name = "helper".into();
    svc_graceful.stop_reason = Some("graceful_stop".into());
    svc_graceful.restart_count = Some(1);
    svc_graceful.max_restarts = Some(3);
    svc_graceful.last_exit_code = None;
    svc_graceful.readiness_configured = Some(false);

    let mut svc_cleanup = sample_service_status(tmpdir.path().join("logs/c.log"));
    svc_cleanup.service_name = "sidecar".into();
    svc_cleanup.stop_reason = Some("cleanup".into());
    svc_cleanup.restart_count = Some(2);
    svc_cleanup.max_restarts = None;
    svc_cleanup.last_exit_code = Some(0);
    svc_cleanup.readiness_configured = None;
    svc_cleanup.healthy = None;
    svc_cleanup.assertions = Some(ServiceAssertionStatus {
        configured: true,
        status: Some("failed".into()),
        expected_exit_code: Some(0),
        artifacts_contain: Some("out.txt".into()),
        duration_seconds: Some(12),
        max_duration_seconds: Some(10),
        failures: vec!["duration exceeded".into()],
    });
    svc_cleanup.placement_mode = Some("distributed".into());
    svc_cleanup.nodes = Some(2);

    let mut ps_verbose = Vec::new();
    write_ps_snapshot(
        &mut ps_verbose,
        &StyleContext::plain(),
        &PsSnapshot {
            record: record.clone(),
            scheduler: SchedulerStatus {
                state: "COMPLETED".into(),
                source: SchedulerSource::Sacct,
                terminal: true,
                failed: false,
                detail: None,
            },
            queue_diagnostics: None,
            log_dir: tmpdir.path().join("logs"),
            services: vec![svc_row.clone(), svc_graceful.clone(), svc_cleanup.clone()],
            attempt: None,
            is_resume: None,
            resume_dir: None,
            phase_strip: None,
            job_started_at_unix: None,
        },
        true,
        None,
    )
    .expect("ps verbose");
    let ps_v_text = String::from_utf8(ps_verbose).expect("utf8");
    assert!(ps_v_text.contains("stopped by complete_on"), "{ps_v_text}");
    assert!(ps_v_text.contains("stopped (graceful)"), "{ps_v_text}");
    assert!(ps_v_text.contains("stopped (cleanup)"), "{ps_v_text}");
    assert!(ps_v_text.contains("4 (max auto 3)"), "{ps_v_text}");
    assert!(ps_v_text.contains("1/3"), "{ps_v_text}");
    assert!(ps_v_text.contains("unchecked"), "{ps_v_text}");
    assert!(ps_v_text.contains("app.log"), "{ps_v_text}");

    // write_status_view covering verification (errors, warnings, ok, empty checks),
    // archive logs, present log with no age, assertions, placement, LocalOnly terminal text
    assert_eq!(
        super::status::scheduler_source_text(SchedulerSource::LocalOnly, true),
        "from saved files; Slurm not asked"
    );
    assert_eq!(
        super::status::scheduler_source_text(SchedulerSource::LocalOnly, false),
        "local-only"
    );

    for (verification, expected) in [
        (
            StatusVerificationReport {
                schema_version: 1,
                ok: false,
                errors: 1,
                warnings: 0,
                checks: vec![
                    StatusVerificationCheck {
                        id: "E1".into(),
                        severity: "error".into(),
                        status: "failed".into(),
                        summary: "script drifted".into(),
                        detail: Some("sha mismatch".into()),
                        suggestion: Some("re-render".into()),
                    },
                    StatusVerificationCheck {
                        id: "W1".into(),
                        severity: "warning".into(),
                        status: "warn".into(),
                        summary: "stale cache".into(),
                        detail: None,
                        suggestion: None,
                    },
                    StatusVerificationCheck {
                        id: "I1".into(),
                        severity: "info".into(),
                        status: "ok".into(),
                        summary: "meta ok".into(),
                        detail: None,
                        suggestion: None,
                    },
                ],
            },
            "drift detected (errors: 1, warnings: 0)",
        ),
        (
            StatusVerificationReport {
                schema_version: 1,
                ok: true,
                errors: 0,
                warnings: 1,
                checks: Vec::new(),
            },
            "warnings (errors: 0, warnings: 1)",
        ),
        (
            StatusVerificationReport {
                schema_version: 1,
                ok: true,
                errors: 0,
                warnings: 0,
                checks: Vec::new(),
            },
            "ok (errors: 0, warnings: 0)",
        ),
    ] {
        let mut present_no_age = svc_cleanup.clone();
        present_no_age.present = true;
        present_no_age.updated_age_seconds = None;
        let status_snap = StatusSnapshot {
            record: record.clone(),
            scheduler: SchedulerStatus {
                state: "COMPLETED".into(),
                source: SchedulerSource::LocalOnly,
                terminal: true,
                failed: false,
                detail: Some("local note".into()),
            },
            queue_diagnostics: Some(QueueDiagnostics {
                pending_reason: None,
                eligible_time: Some("2026-01-01T00:00:00Z".into()),
                start_time: Some("2026-01-01T00:01:00Z".into()),
            }),
            array: None,
            verification: Some(verification),
            log_dir: tmpdir.path().join("logs"),
            batch_log: BatchLogStatus {
                path: tmpdir.path().join("slurm-4242.out"),
                present: false,
                updated_at: None,
                updated_age_seconds: None,
            },
            services: vec![present_no_age],
            telemetry_coverage: Vec::new(),
            watchdog: None,
            attempt: None,
            is_resume: Some(false),
            resume_dir: Some(tmpdir.path().join("prev")),
            attention: Default::default(),
            freshness: Default::default(),
            phase_strip: None,
            job_started_at_unix: None,
        };
        let mut buf = Vec::new();
        super::status::write_status_view(
            &mut buf,
            &StyleContext::plain(),
            &status_snap,
            None,
            StatusView {
                archive: true,
                details: true,
                logs: true,
                cwd: None,
            },
        )
        .expect("status view");
        let text = String::from_utf8(buf).expect("utf8");
        assert!(text.contains(expected), "missing {expected:?} in:\n{text}");
        assert!(text.contains("not exported"), "{text}");
        assert!(text.contains("present"), "{text}");
        assert!(text.contains("duration exceeded"), "{text}");
        assert!(text.contains("distributed nodes=2"), "{text}");
    }

    // write_no_logs archive branch
    let mut no_logs = Vec::new();
    write_no_logs(&mut no_logs, &StyleContext::plain(), true, true).expect("no logs archive");
    assert!(
        String::from_utf8(no_logs)
            .expect("utf8")
            .contains("not part of this export")
    );
}
