use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::Command;
use std::sync::OnceLock;

use super::*;
use crate::cluster::{ClusterProfile, DistributedProfile, RuntimeAvailability};
use crate::planner::{ServicePlacement, ServicePlacementMode};
use crate::spec::{
    ComposeSpec, DependencyCondition, DependsOnSpec, EnvironmentSpec, MpiConfig, MpiProfile,
    MpiType, ParallelismConfig, ReadinessSpec, ResumeConfig, RuntimeConfig, RuntimeGpuPolicy,
    ScratchCleanupPolicy, ScratchConfig, ServiceAssertSpec, ServiceDependency,
    ServiceEventHookSpec, ServiceFailureMode, ServiceFailurePolicy, ServiceHookContext,
    ServiceHookEvent, ServiceHookSpec, ServiceScratchConfig, ServiceSlurmConfig, ServiceSpec,
    SignalConfig, SignalName, SignalShellTarget, SlurmConfig, StageInConfig, StageMode,
    StageOutConfig, StageOutWhen,
};

mod execution;

fn runtime_service() -> RuntimeService {
    RuntimeService {
        read_only: false,
        name: "worker".into(),
        runtime_image: PathBuf::from("/shared/cache/worker.sqsh"),
        execution: ExecutionSpec::Exec(vec!["/bin/app".into(), "--port".into(), "8080".into()]),
        environment: vec![("A".into(), "B".into())],
        volumes: vec!["/shared/data:/data".into()],
        working_dir: Some("/workspace".into()),
        wrap: None,
        depends_on: Vec::new(),
        readiness: Some(ReadinessSpec::Tcp {
            host: Some("127.0.0.1".into()),
            port: 8080,
            timeout: Some(crate::spec::SpecDuration(20)),
        }),
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::LocalSqsh(PathBuf::from("/shared/cache/worker.sqsh")),
    }
}

fn assert_render_contract(plan: &RuntimePlan) {
    let script = render_script(plan).expect("script");
    assert_bash_syntax(&script);
    assert_eq!(
        script.matches("  register_service ").count(),
        plan.ordered_services.len(),
        "rendered script should register each planned service exactly once"
    );
    for array in [
        "SERVICE_PIDS",
        "SERVICE_NAMES",
        "SERVICE_STEP_NAMES",
        "SERVICE_LOG_PATHS",
        "SERVICE_HEALTHY",
        "SERVICE_COMPLETED_SUCCESSFULLY",
        "SERVICE_READINESS_CONFIGURED",
        "SERVICE_READINESS_SETTLED",
        "SERVICE_FAILURE_POLICY_MODE",
        "SERVICE_MAX_RESTARTS",
        "SERVICE_BACKOFF_SECONDS",
        "SERVICE_WINDOW_SECONDS",
        "SERVICE_MAX_RESTARTS_IN_WINDOW",
        "SERVICE_RESTART_COUNT",
        "SERVICE_RESTART_FAILURES_IN_WINDOW",
        "SERVICE_RESTART_FAILURE_TIMESTAMPS",
        "SERVICE_LAST_EXIT_CODE",
        "SERVICE_STARTED_AT",
        "SERVICE_LAST_STARTED_AT",
        "SERVICE_FINISHED_AT",
        "SERVICE_BACKOFF_UNTIL_UNIX",
        "SERVICE_FIRST_FAILURE_AT",
        "SERVICE_FIRST_FAILURE_EXIT_CODE",
        "SERVICE_FIRST_FAILURE_NODE",
        "SERVICE_FIRST_FAILURE_RANK",
        "SERVICE_PLACEMENT_MODE",
        "SERVICE_STEP_NODES",
        "SERVICE_STEP_NTASKS",
        "SERVICE_STEP_NTASKS_PER_NODE",
        "SERVICE_STEP_NODELIST",
        "SERVICE_HOST_EPILOGUE_SCRIPTS",
        "SERVICE_HOST_EPILOGUE_RAN",
        "SERVICE_EVENT_HOOK_MANIFESTS",
        "SERVICE_LAUNCH_FNS",
        "SERVICE_DEPENDENTS",
    ] {
        assert!(
            script.contains(&format!("{array}=()")),
            "missing {array} initialization"
        );
        assert!(
            script.contains(&format!("{array}+=(")),
            "missing {array} append in register_service"
        );
    }
}

fn assert_bash_syntax(script: &str) {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let script_path = tmpdir.path().join("rendered.sbatch");
    fs::write(&script_path, script).expect("write rendered script");
    let output = Command::new(bash_executable())
        .arg("-n")
        .arg(&script_path)
        .output()
        .expect("bash -n");
    assert!(
        output.status.success(),
        "rendered script failed bash -n\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn bash_executable() -> &'static std::path::Path {
    static BASH: OnceLock<PathBuf> = OnceLock::new();
    BASH.get_or_init(resolve_test_bash).as_path()
}

fn resolve_test_bash() -> PathBuf {
    if let Some(path) = std::env::var_os("HPC_COMPOSE_TEST_BASH") {
        let path = PathBuf::from(path);
        if bash_supports_associative_arrays(&path) {
            return path;
        }
    }
    for candidate in [
        PathBuf::from("/opt/homebrew/bin/bash"),
        PathBuf::from("/usr/local/bin/bash"),
        PathBuf::from("bash"),
        PathBuf::from("/bin/bash"),
    ] {
        if bash_supports_associative_arrays(&candidate) {
            return candidate;
        }
    }
    PathBuf::from("bash")
}

fn bash_supports_associative_arrays(path: &std::path::Path) -> bool {
    Command::new(path)
        .arg("-c")
        .arg("declare -A h=([x]=y); [[ ${h[x]} == y ]]")
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn embedded_local_srun_shim(script: &str) -> &str {
    let heredoc_start = "cat > \"$HPC_COMPOSE_LOCAL_BIN_DIR/srun\" <<'HPC_COMPOSE_LOCAL_SRUN'\n";
    let body = script
        .split_once(heredoc_start)
        .expect("local launcher should write srun shim")
        .1;
    body.split_once("\nHPC_COMPOSE_LOCAL_SRUN\n")
        .expect("local launcher should terminate srun shim heredoc")
        .0
}

fn shell_function_definitions<'a>(script: &'a str, name: &str) -> Vec<&'a str> {
    let header = format!("{name}() {{\n");
    script
        .match_indices(&header)
        .map(|(start, _)| {
            let function = &script[start..];
            let end = function
                .find("\n}\n\n")
                .expect("rendered shell function should end with a trailing blank line")
                + "\n}\n\n".len();
            &function[..end]
        })
        .collect()
}

fn write_executable(path: &std::path::Path, body: &str) {
    fs::write(path, body).expect("write script");
    let mut perms = fs::metadata(path).expect("meta").permissions();
    perms.set_mode(0o755);
    fs::set_permissions(path, perms).expect("chmod");
}

fn write_fake_runtime_srun(tmpdir: &std::path::Path) {
    let srun = tmpdir.join("srun");
    write_executable(
        &srun,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
container_mounts=""
for arg in "$@"; do
  case "$arg" in
    --container-mounts=*)
      container_mounts="${arg#--container-mounts=}"
      ;;
  esac
done
job_mount=""
IFS=',' read -r -a mount_items <<< "$container_mounts"
for mount in "${mount_items[@]}"; do
  host="${mount%%:*}"
  dest="${mount#*:}"
  if [[ "$dest" == "/hpc-compose/job" ]]; then
    job_mount="$host"
  fi
done
printf 'resume_dir=%s attempt=%s is_resume=%s\n' "${HPC_COMPOSE_RESUME_DIR:-}" "${HPC_COMPOSE_ATTEMPT:-}" "${HPC_COMPOSE_IS_RESUME:-}"
printf 'node_meta=%s|%s|%s|%s\n' "${HPC_COMPOSE_PRIMARY_NODE:-}" "${HPC_COMPOSE_NODE_COUNT:-}" "${HPC_COMPOSE_NODELIST:-}" "${HPC_COMPOSE_NODELIST_FILE:-}"
printf 'service_node_meta=%s|%s|%s|%s\n' "${HPC_COMPOSE_SERVICE_PRIMARY_NODE:-}" "${HPC_COMPOSE_SERVICE_NODE_COUNT:-}" "${HPC_COMPOSE_SERVICE_NODELIST:-}" "${HPC_COMPOSE_SERVICE_NODELIST_FILE:-}"
if [[ -n "$job_mount" ]]; then
  mkdir -p "$job_mount/checkpoints"
  printf 'checkpoint %s\n' "${HPC_COMPOSE_ATTEMPT:-missing}" > "$job_mount/checkpoints/checkpoint-${HPC_COMPOSE_ATTEMPT:-missing}.txt"
fi
"#,
    );
    write_fake_scontrol(tmpdir);
}

fn write_fake_runtime_srun_with_dependency_restart(tmpdir: &std::path::Path) {
    let srun = tmpdir.join("srun");
    write_executable(
        &srun,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
job_name=""
for arg in "$@"; do
  case "$arg" in
    --job-name=*)
      job_name="${arg#--job-name=}"
      break
      ;;
  esac
done
state_root="${SLURM_SUBMIT_DIR:-$PWD}/.hpc-compose/fake-runtime-srun"
mkdir -p "$state_root"
key="$(printf '%s' "$job_name" | tr -c 'A-Za-z0-9._-' '_')"
count_file="$state_root/${key}.count"
count=0
if [[ -f "$count_file" ]]; then
  count="$(cat "$count_file")"
fi
count=$((count + 1))
echo "$count" > "$count_file"
case "$job_name" in
  hpc-compose:api)
    if (( count == 1 )); then
      exit 41
    fi
    sleep 2
    exit 0
    ;;
  *)
    exit 0
    ;;
esac
"#,
    );
    write_fake_scontrol(tmpdir);
}

fn write_fake_runtime_srun_exit_sequence(
    tmpdir: &std::path::Path,
    service_name: &str,
    exits: &[i32],
) {
    let srun = tmpdir.join("srun");
    let mut exit_cases = String::new();
    for (index, code) in exits.iter().enumerate() {
        exit_cases.push_str(&format!("    {}) exit {code} ;;\n", index + 1));
    }
    let fallback_exit = exits.last().copied().unwrap_or(0);
    write_executable(
        &srun,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
if [[ "${{1:-}}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
job_name=""
for arg in "$@"; do
  case "$arg" in
    --job-name=*)
      job_name="${{arg#--job-name=}}"
      break
      ;;
  esac
done
state_root="${{SLURM_SUBMIT_DIR:-$PWD}}/.hpc-compose/fake-runtime-srun"
mkdir -p "$state_root"
key="$(printf '%s' "$job_name" | tr -c 'A-Za-z0-9._-' '_')"
count_file="$state_root/${{key}}.count"
count=0
if [[ -f "$count_file" ]]; then
  count="$(cat "$count_file")"
fi
count=$((count + 1))
echo "$count" > "$count_file"
if [[ "$job_name" == {} ]]; then
  case "$count" in
{}    *) exit {} ;;
  esac
fi
exit 0
"#,
            shell_quote(&format!("hpc-compose:{service_name}")),
            exit_cases,
            fallback_exit
        ),
    );
    write_fake_scontrol(tmpdir);
}

fn write_fake_scontrol(tmpdir: &std::path::Path) {
    let scontrol = tmpdir.join("scontrol");
    write_executable(
        &scontrol,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "show" && "${2:-}" == "hostnames" ]]; then
  if [[ $# -ge 3 ]]; then
    raw="${3//,/ }"
    for host in $raw; do
      printf '%s\n' "$host"
    done
  fi
  exit 0
fi
echo "unsupported scontrol invocation" >&2
exit 1
"#,
    );
}

fn run_rendered_script_output(
    tmpdir: &std::path::Path,
    script_path: &std::path::Path,
    restart_count: u32,
) -> std::process::Output {
    let mut path = std::ffi::OsString::from(tmpdir.as_os_str());
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());
    Command::new(bash_executable())
        .arg(script_path)
        .current_dir(tmpdir)
        .env("PATH", path)
        .env("SLURM_JOB_ID", "12345")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("SLURMD_NODENAME", "node01")
        .env("SLURM_SUBMIT_DIR", tmpdir)
        .env("SLURM_RESTART_COUNT", restart_count.to_string())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .output()
        .expect("run rendered script")
}

fn run_rendered_script(
    tmpdir: &std::path::Path,
    script_path: &std::path::Path,
    restart_count: u32,
) {
    let output = run_rendered_script_output(tmpdir, script_path, restart_count);
    assert!(
        output.status.success(),
        "script failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn exec_form_preserves_argv() {
    let service = runtime_service();
    let argv = execution_argv(&service.execution, service.working_dir.as_deref());
    assert_eq!(argv[0], "/bin/sh");
    assert_eq!(argv[5], "/bin/app");
    assert_eq!(argv[6], "--port");
    assert_eq!(argv[7], "8080");
}

#[test]
fn local_launcher_strips_sbatch_and_keeps_shims_shell_syntax_valid() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("00:10:00".into()),
            mem: Some("4G".into()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_local_script_with_options(
        &plan,
        "local job 1",
        "/opt/enroot/bin/enroot",
        &LocalRenderOptions {
            dev_reload: true,
            runtime_root: None,
            ..LocalRenderOptions::default()
        },
    )
    .expect("local launcher");
    assert_bash_syntax(&script);
    assert_bash_syntax(embedded_local_srun_shim(&script));
    assert!(script.starts_with("#!/bin/bash\nset -euo pipefail\n"));
    assert!(!script.lines().any(|line| line.starts_with("#SBATCH ")));
    assert!(script.contains("export SLURM_JOB_ID='local job 1'"));
    assert!(script.contains("export HPC_COMPOSE_BACKEND_OVERRIDE=\"local\""));
    assert!(script.contains("export HPC_COMPOSE_DEV_CONTROL_DIR="));
    assert!(script.contains("export HPC_COMPOSE_LOCAL_ENROOT_BIN='/opt/enroot/bin/enroot'"));
    assert!(script.contains("cat > \"$HPC_COMPOSE_LOCAL_BIN_DIR/srun\""));
    assert!(script.contains("exec \"$enroot_bin\" start"));
}

#[test]
fn local_launcher_bakes_runtime_root_override_into_job_root() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };
    let script = render_local_script_with_options(
        &plan,
        "local-1",
        "/opt/enroot/bin/enroot",
        &LocalRenderOptions {
            dev_reload: true,
            runtime_root: Some(PathBuf::from("/shared/runs/.hpc-compose")),
            ..LocalRenderOptions::default()
        },
    )
    .expect("local launcher");
    // The body's JOB_ROOT and the supervisor dirs must all resolve under the
    // baked override so they match the submission record (no $SLURM_SUBMIT_DIR).
    assert!(script.contains("JOB_ROOT='/shared/runs/.hpc-compose'/\"${SLURM_JOB_ID}\""));
    assert!(
        script
            .contains("HPC_COMPOSE_LOCAL_JOB_ROOT='/shared/runs/.hpc-compose'/\"${SLURM_JOB_ID}\"")
    );
    assert!(script.contains(
        "export HPC_COMPOSE_DEV_CONTROL_DIR=\"$HPC_COMPOSE_LOCAL_JOB_ROOT/dev-control\""
    ));
    assert!(
        script.contains("HPC_COMPOSE_LOCAL_BIN_DIR=\"$HPC_COMPOSE_LOCAL_JOB_ROOT/.local-bin\"")
    );
}

#[test]
fn local_launcher_apptainer_backend_uses_apptainer_runtime_wrapper() {
    let mut service = runtime_service();
    service.runtime_image = PathBuf::from("/shared/cache/worker.sif");
    service.source = crate::planner::ImageSource::LocalSif(service.runtime_image.clone());
    service.volumes = vec!["/shared/data:/data:ro".into()];
    let plan = RuntimePlan {
        name: "apptainer-local".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            verify: None,
            isolation: None,
            backend: RuntimeBackend::Apptainer,
            gpu: RuntimeGpuPolicy::Auto,
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };

    let script = render_local_script_with_options(
        &plan,
        "local-1",
        "/opt/enroot/bin/enroot",
        &LocalRenderOptions {
            apptainer_bin: "/opt/site/bin/apptainer".into(),
            ..LocalRenderOptions::default()
        },
    )
    .expect("local launcher");
    assert_bash_syntax(&script);
    assert!(script.contains("local -a runtime_cmd=('/opt/site/bin/apptainer' 'exec')"));
    assert!(script.contains("runtime_cmd+=(--bind \"$runtime_mounts\")"));
    assert!(!script.contains("srun_cmd+=(--container-image="));
    assert!(!script.contains("srun_cmd+=(\"--container-mounts="));
}

#[test]
fn render_uses_prepared_paths_and_readiness() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("00:10:00".into()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };
    let script = render_script(&plan).expect("script");
    assert!(script.contains("/shared/cache/worker.sqsh"));
    assert!(script.contains("wait_for_tcp"));
    assert!(script.contains("/bin/app"));
    assert!(script.contains("--container-image='/shared/cache/worker.sqsh'"));
    assert!(script.contains("--container-env=A"));
    assert!(script.contains("build_pyxis_mounts"));
    assert!(script.contains("$JOB_TMP:/hpc-compose/job"));
    assert!(script.contains("STATE_FILE=\"$JOB_TMP/state.json\""));
    assert!(script.contains("write_state_file"));
    assert!(script.contains("/scratch:/scratch"));
    assert!(script.contains("/usr/lib64/slurm/libslurmfull.so"));
    assert!(script.contains("/etc/slurm/task_prolog.hk:/etc/slurm/task_prolog"));
    // Lifecycle markers make the container-launch gap and the command exit visible
    // inline in the service log (so a run no longer "appears paused" before output).
    assert!(script.contains("container starting via srun"));
    assert!(script.contains("command exited rc=%s"));
}

#[test]
fn job_root_is_baked_literal_when_runtime_root_is_provided() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };

    // Dry-run preview keeps the portable, machine-independent form so previews
    // and their snapshots stay stable.
    let preview = render_script(&plan).expect("preview script");
    assert!(
        preview.contains("JOB_ROOT=\"${SLURM_SUBMIT_DIR:-$PWD}/.hpc-compose/${SLURM_JOB_ID}\"")
    );

    // A real submission bakes the resolved absolute runtime root, so the job
    // body no longer depends on $SLURM_SUBMIT_DIR being set or shared-visible.
    let baked = render_script_with_options(
        &plan,
        &RenderOptions {
            runtime_root: Some(PathBuf::from("/home/u/proj/.hpc-compose")),
            ..RenderOptions::default()
        },
    )
    .expect("baked script");
    assert!(baked.contains("JOB_ROOT='/home/u/proj/.hpc-compose'/\"${SLURM_JOB_ID}\""));
    assert!(
        !baked.contains("SLURM_SUBMIT_DIR:-$PWD"),
        "baked JOB_ROOT must not fall back to $SLURM_SUBMIT_DIR"
    );
}

#[test]
fn allocation_cpus_per_task_reaches_steps_on_every_slurm_version() {
    // Regression: Slurm 22.05-23.02 no longer passes the allocation's
    // --cpus-per-task to srun, so steps without their own value would
    // silently run on the default single CPU instead of the allocation value.
    let mut plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            cpus_per_task: Some(8),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };
    let script = render_script(&plan).expect("script");
    assert!(script.contains("export SRUN_CPUS_PER_TASK=\"$SLURM_CPUS_PER_TASK\""));
    assert!(!script.contains("unset SRUN_CPUS_PER_TASK"));
    assert_bash_syntax(&script);

    // A service sized by cpus_per_gpu must not also inherit CPUs per task.
    plan.ordered_services[0].slurm.cpus_per_gpu = Some(4);
    let script = render_script(&plan).expect("script");
    assert!(script.contains("unset SRUN_CPUS_PER_TASK SLURM_CPUS_PER_TASK"));

    plan.slurm.cpus_per_task = None;
    plan.ordered_services[0].slurm.cpus_per_gpu = None;
    let script = render_script(&plan).expect("script");
    assert!(!script.contains("SRUN_CPUS_PER_TASK"));
}

#[test]
fn header_values_with_line_breaks_are_rejected_at_render_time() {
    // Defense in depth for values that bypass spec validation (the resolved
    // runtime root comes from the project directory when unset).
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };
    let err = render_script_with_options(
        &plan,
        &RenderOptions {
            runtime_root: Some(PathBuf::from("/home/u/proj\n#SBATCH hetjob/.hpc-compose")),
            ..RenderOptions::default()
        },
    )
    .expect_err("runtime root with a newline");
    assert!(format!("{err:#}").contains("runtime root must not contain line breaks"));

    let named = RuntimePlan {
        name: "demo\r#SBATCH --nodes=1-4".into(),
        ..plan
    };
    let err = render_script(&named).expect_err("job name with a carriage return");
    assert!(format!("{err:#}").contains("job name must not contain line breaks"));
}

#[test]
fn default_output_directive_is_baked_only_for_real_submits() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };

    // Preview (runtime_root == None): keep Slurm's default, emit no --output.
    let preview = render_script(&plan).expect("preview script");
    assert!(!preview.contains("#SBATCH --output="));

    // Real submission: bake a literal --output under the hidden job-id-free dir.
    let baked = render_script_with_options(
        &plan,
        &RenderOptions {
            runtime_root: Some(PathBuf::from("/home/u/proj/.hpc-compose")),
            ..RenderOptions::default()
        },
    )
    .expect("baked script");
    assert!(baked.contains("#SBATCH --output=/home/u/proj/.hpc-compose/logs/hpc-compose-%j.out"));

    let mut path_like_name = plan.clone();
    path_like_name.name = "team/demo".into();
    let baked = render_script_with_options(
        &path_like_name,
        &RenderOptions {
            runtime_root: Some(PathBuf::from("/home/u/proj/.hpc-compose")),
            ..RenderOptions::default()
        },
    )
    .expect("path-like name script");
    assert!(
        baked.contains("#SBATCH --output=/home/u/proj/.hpc-compose/logs/hpc-compose-%j.out"),
        "default output must not include raw job names as path components"
    );
}

#[test]
fn runtime_cache_cleanup_defaults_to_never_and_honors_policy() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };
    let script = render_script(&plan).expect("script");
    // Helper is always defined; default policy is a no-op; trap always calls it.
    assert!(script.contains("cleanup_runtime_cache() {"));
    assert!(script.contains("RUNTIME_CACHE_CLEANUP_POLICY='never'"));
    assert!(script.contains("cleanup_runtime_cache \"$code\" || true"));

    let mut always = plan.clone();
    always.slurm.cleanup.runtime_cache = crate::spec::RuntimeCacheCleanupPolicy::Always;
    let script = render_script(&always).expect("always script");
    assert!(script.contains("RUNTIME_CACHE_CLEANUP_POLICY='always'"));
}

#[test]
fn render_contract_holds_for_single_service_dependency_and_distributed_plans() {
    let single = RuntimePlan {
        name: "single".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };
    assert_render_contract(&single);

    let mut provider = runtime_service();
    provider.name = "api".into();
    provider.readiness = Some(ReadinessSpec::Sleep {
        duration: crate::spec::SpecDuration(1),
    });
    let mut client = runtime_service();
    client.name = "client".into();
    client.depends_on = vec![ServiceDependency {
        name: "api".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];
    client.readiness = None;
    let dependency = RuntimePlan {
        name: "dependency".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![provider, client],
    };
    assert_render_contract(&dependency);

    let mut distributed = runtime_service();
    distributed.name = "trainer".into();
    distributed.placement = ServicePlacement {
        mode: crate::planner::ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: Some(4),
        ntasks_per_node: Some(2),
        node_indices: Some(vec![0, 1]),
        ..ServicePlacement::default()
    };
    distributed.slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmix").expect("mpi type"),
        profile: Some(MpiProfile::Openmpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    distributed.readiness = Some(ReadinessSpec::Sleep {
        duration: crate::spec::SpecDuration(1),
    });
    let distributed_plan = RuntimePlan {
        name: "distributed".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            metrics: Some(crate::spec::MetricsConfig {
                enabled: Some(true),
                interval: Some(crate::spec::SpecDuration(5)),
                collectors: vec![MetricsCollector::Slurm],
            }),
            artifacts: Some(crate::spec::ArtifactsConfig {
                collect: ArtifactCollectPolicy::Always,
                export_dir: Some("./results/${SLURM_JOB_ID}".into()),
                paths: vec!["/hpc-compose/job/metrics/**".into()],
                bundles: BTreeMap::new(),
                ..Default::default()
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![distributed],
    };
    assert_render_contract(&distributed_plan);
}

#[test]
fn render_includes_http_readiness_helper() {
    let mut service = runtime_service();
    service.readiness = Some(ReadinessSpec::Http {
        url: "http://127.0.0.1:8080/health".into(),
        status_code: 200,
        timeout: Some(crate::spec::SpecDuration(30)),
    });
    let plan = RuntimePlan {
        name: "http-test".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let script = render_script(&plan).expect("script");
    assert!(script.contains("wait_for_http()"));
    assert!(script.contains("curl --silent"));
    assert!(
        script.contains("wait_for_http \"$pid\" \"$name\" 'http://127.0.0.1:8080/health' 200 30")
    );
}

#[test]
fn render_apptainer_backend_uses_host_runtime_wrapper() {
    let mut service = runtime_service();
    service.runtime_image = PathBuf::from("/shared/cache/worker.sif");
    service.source = crate::planner::ImageSource::LocalSif(service.runtime_image.clone());
    service.volumes = vec!["/shared/data:/data:ro".into()];
    let plan = RuntimePlan {
        name: "apptainer-demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            verify: None,
            isolation: None,
            backend: RuntimeBackend::Apptainer,
            gpu: RuntimeGpuPolicy::Nvidia,
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("local -a runtime_cmd=('apptainer' 'exec')"));
    assert!(script.contains("runtime_cmd+=(--nv)"));
    assert!(script.contains("runtime_cmd+=(--bind \"$runtime_mounts\")"));
    assert!(script.contains("/shared/cache/worker.sif"));
    assert!(!script.contains("--container-image="));
    assert!(!script.contains("--container-env="));
}

#[test]
fn render_apptainer_and_singularity_honor_binary_overrides() {
    let mut service = runtime_service();
    service.runtime_image = PathBuf::from("/shared/cache/worker.sif");
    service.source = crate::planner::ImageSource::LocalSif(service.runtime_image.clone());

    let apptainer_plan = RuntimePlan {
        name: "apptainer-demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            verify: None,
            isolation: None,
            backend: RuntimeBackend::Apptainer,
            gpu: RuntimeGpuPolicy::Auto,
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![service.clone()],
    };
    let script = render_script_with_options(
        &apptainer_plan,
        &RenderOptions {
            apptainer_bin: "/opt/site/bin/apptainer".into(),
            singularity_bin: "/opt/site/bin/singularity".into(),
            huggingface_cli_bin: "huggingface-cli".into(),
            cluster_profile: None,
            runtime_root: None,
            annotate: false,
        },
    )
    .expect("script");
    assert!(script.contains("local -a runtime_cmd=('/opt/site/bin/apptainer' 'exec')"));

    let singularity_plan = RuntimePlan {
        runtime: RuntimeConfig {
            verify: None,
            isolation: None,
            backend: RuntimeBackend::Singularity,
            gpu: RuntimeGpuPolicy::Auto,
        },
        ordered_services: vec![service],
        ..apptainer_plan
    };
    let script = render_script_with_options(
        &singularity_plan,
        &RenderOptions {
            apptainer_bin: "/opt/site/bin/apptainer".into(),
            singularity_bin: "/opt/site/bin/singularity".into(),
            huggingface_cli_bin: "huggingface-cli".into(),
            cluster_profile: None,
            runtime_root: None,
            annotate: false,
        },
    )
    .expect("script");
    assert!(script.contains("local -a runtime_cmd=('/opt/site/bin/singularity' 'exec')"));
}

#[test]
fn render_scratch_staging_and_burst_buffer_directives() {
    let plan = RuntimePlan {
        name: "scratch-demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            scratch: Some(ScratchConfig {
                scope: crate::spec::ScratchScope::Shared,
                base: "/scratch/jobs".into(),
                mount: "/scratch".into(),
                cleanup: ScratchCleanupPolicy::OnSuccess,
            }),
            stage_in: vec![StageInConfig {
                from: Some("/shared/input".into()),
                to: "/scratch/input".into(),
                mode: StageMode::Rsync,
                hf: None,
            }],
            stage_out: vec![StageOutConfig {
                from: "/scratch/output".into(),
                to: "/shared/output/${SLURM_JOB_ID}".into(),
                when: StageOutWhen::Always,
                mode: StageMode::Copy,
            }],
            burst_buffer: Some(crate::spec::BurstBufferConfig {
                directives: vec!["#BB create_persistent name=data capacity=100G".into()],
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("#BB create_persistent name=data capacity=100G"));
    assert!(script.contains("SCRATCH_HOST_PATH=\"$SCRATCH_BASE/${SLURM_JOB_ID}\""));
    assert!(script.contains("append_unique_mount \"$SCRATCH_HOST_PATH:$SCRATCH_CONTAINER_PATH\""));
    assert!(script.contains(
        "  local HPC_COMPOSE_SERVICE_SCRATCH_ENABLED=\"$scratch_enabled\"\n  runtime_mounts=$(build_pyxis_mounts \"${service_mounts[@]+\"${service_mounts[@]}\"}\") || return $?"
    ));
    assert!(!script.contains(
            "HPC_COMPOSE_SERVICE_SCRATCH_ENABLED=\"$scratch_enabled\" runtime_mounts=$(build_pyxis_mounts"
        ));
    assert!(script.contains("STAGE_IN_FROM=('/shared/input')"));
    assert!(script.contains("stage_in_paths"));
    assert!(script.contains("stage_out_paths \"$code\" || stage_out_status=$?"));
    assert!(script.contains("if (( scratch_initialized && stage_out_status == 0 ));"));
    assert!(script.contains("cleanup_scratch \"$code\" || true"));
}

#[test]
fn hf_stage_in_renders_cluster_side_download_not_a_mount() {
    let plan = RuntimePlan {
        name: "hf-demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            stage_in: vec![
                StageInConfig {
                    from: None,
                    to: "/models/llama".into(),
                    mode: StageMode::Rsync,
                    hf: Some(crate::spec::HfStageSource {
                        repo: "meta-llama/Llama-3.1-8B".into(),
                        revision: "abc1234def".into(),
                        kind: crate::spec::HfStageKind::Model,
                    }),
                },
                // A path entry alongside hf stays on the rsync/cp path unchanged.
                StageInConfig {
                    from: Some("/shared/input".into()),
                    to: "/scratch/input".into(),
                    mode: StageMode::Copy,
                    hf: None,
                },
            ],
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script_with_options(
        &plan,
        &RenderOptions {
            huggingface_cli_bin: "/opt/hf/huggingface-cli".into(),
            ..RenderOptions::default()
        },
    )
    .expect("script");

    // The cluster-side download is emitted with the configured CLI, pinned
    // revision, and a temp --local-dir; never as an hf:// mount argument.
    assert!(
        script.contains(
            "'/opt/hf/huggingface-cli' download 'meta-llama/Llama-3.1-8B' --revision 'abc1234def' --local-dir \"$hf_tmp\""
        ),
        "expected guarded huggingface-cli download line; got:\n{script}"
    );
    // Atomic into the CAS path: temp dir + rename under a best-effort flock so
    // concurrent array tasks can't corrupt the shared store.
    assert!(script.contains("flock 9"), "flock-guarded; got:\n{script}");
    assert!(
        script.contains("mv \"$hf_tmp\" \"$HF_STAGE_TARGET\""),
        "atomic rename into the CAS dir; got:\n{script}"
    );
    assert!(
        script.contains("/shared/cache/models/"),
        "downloads into CAS path"
    );
    assert!(script.contains("stage_in_huggingface_artifacts"));
    // Guarded so a repeated job reuses the staged weights.
    assert!(script.contains(".hpc-compose-hf-complete"));
    // Never mounts/binds the hf:// URI and never inlines the token.
    assert!(!script.contains("hf://"), "no literal hf:// in the script");
    assert!(
        !script.contains("HF_TOKEN"),
        "HF_TOKEN must never be inlined"
    );
    // The path entry's existing rsync/cp behavior is untouched.
    assert!(script.contains("STAGE_IN_FROM=('/shared/input')"));
}

#[test]
fn hf_stage_in_preserves_exact_cache_paths_and_commands_for_each_kind() {
    let plan = RuntimePlan {
        name: "hf-command-contract".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            stage_in: vec![
                StageInConfig {
                    from: None,
                    to: "/models/llama".into(),
                    mode: StageMode::Rsync,
                    hf: Some(crate::spec::HfStageSource {
                        repo: "meta-llama/Llama-3.1-8B".into(),
                        revision: "abc1234def".into(),
                        kind: crate::spec::HfStageKind::Model,
                    }),
                },
                StageInConfig {
                    from: None,
                    to: "/datasets/cifar10".into(),
                    mode: StageMode::Rsync,
                    hf: Some(crate::spec::HfStageSource {
                        repo: "org/cifar10".into(),
                        revision: "v1".into(),
                        kind: crate::spec::HfStageKind::Dataset,
                    }),
                },
            ],
            ..SlurmConfig::default()
        },
        ordered_services: Vec::new(),
    };
    let mut rendered = String::new();

    stage::render_hf_stage_in(&mut rendered, &plan, "/opt/hf/huggingface-cli");

    assert_eq!(
        rendered,
        concat!(
            "# Stage in HuggingFace artifacts (downloaded inside the allocation).\n",
            "stage_in_huggingface_artifacts() {\n",
            "  echo 'Staging in HuggingFace model' 'meta-llama/Llama-3.1-8B'@'abc1234def' '->' '/shared/cache/models/a6095d1e1fcefd51'\n",
            "  HF_STAGE_TARGET='/shared/cache/models/a6095d1e1fcefd51'\n",
            "  HF_STAGE_MARKER=\"$HF_STAGE_TARGET/\"'.hpc-compose-hf-complete'\n",
            "  if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
            "    mkdir -p \"$(dirname \"$HF_STAGE_TARGET\")\"\n",
            "    (\n",
            "      if command -v flock >/dev/null 2>&1; then flock 9; fi\n",
            "      if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
            "        hf_tmp=\"$(mktemp -d \"$(dirname \"$HF_STAGE_TARGET\")/.hf-stage.XXXXXX\")\"\n",
            "        '/opt/hf/huggingface-cli' download 'meta-llama/Llama-3.1-8B' --revision 'abc1234def' --local-dir \"$hf_tmp\"\n",
            "        rm -rf \"$HF_STAGE_TARGET\"\n",
            "        mv \"$hf_tmp\" \"$HF_STAGE_TARGET\"\n",
            "        touch \"$HF_STAGE_MARKER\"\n",
            "      fi\n",
            "    ) 9>\"$HF_STAGE_TARGET.lock\"\n",
            "  fi\n",
            "  local hf_stage_to\n",
            "  scratch_host_path_for '/models/llama' hf_stage_to\n",
            "  stage_copy_path \"$HF_STAGE_TARGET\"/. \"$hf_stage_to\" copy\n",
            "  echo 'Staging in HuggingFace dataset' 'org/cifar10'@'v1' '->' '/shared/cache/datasets/b54f97fdbdbf08d0'\n",
            "  HF_STAGE_TARGET='/shared/cache/datasets/b54f97fdbdbf08d0'\n",
            "  HF_STAGE_MARKER=\"$HF_STAGE_TARGET/\"'.hpc-compose-hf-complete'\n",
            "  if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
            "    mkdir -p \"$(dirname \"$HF_STAGE_TARGET\")\"\n",
            "    (\n",
            "      if command -v flock >/dev/null 2>&1; then flock 9; fi\n",
            "      if [ ! -e \"$HF_STAGE_MARKER\" ]; then\n",
            "        hf_tmp=\"$(mktemp -d \"$(dirname \"$HF_STAGE_TARGET\")/.hf-stage.XXXXXX\")\"\n",
            "        '/opt/hf/huggingface-cli' download 'org/cifar10' --repo-type dataset --revision 'v1' --local-dir \"$hf_tmp\"\n",
            "        rm -rf \"$HF_STAGE_TARGET\"\n",
            "        mv \"$hf_tmp\" \"$HF_STAGE_TARGET\"\n",
            "        touch \"$HF_STAGE_MARKER\"\n",
            "      fi\n",
            "    ) 9>\"$HF_STAGE_TARGET.lock\"\n",
            "  fi\n",
            "  local hf_stage_to\n",
            "  scratch_host_path_for '/datasets/cifar10' hf_stage_to\n",
            "  stage_copy_path \"$HF_STAGE_TARGET\"/. \"$hf_stage_to\" copy\n",
            "}\n\n",
        )
    );
}

#[test]
fn hf_stage_in_resolves_scratch_destination_before_copying() {
    let plan = RuntimePlan {
        name: "hf-scratch-demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            scratch: Some(ScratchConfig {
                scope: crate::spec::ScratchScope::Shared,
                base: "/scratch/jobs".into(),
                mount: "/scratch".into(),
                cleanup: ScratchCleanupPolicy::OnSuccess,
            }),
            stage_in: vec![StageInConfig {
                from: None,
                to: "/scratch/models/user's llama".into(),
                mode: StageMode::Rsync,
                hf: Some(crate::spec::HfStageSource {
                    repo: "meta-llama/Llama-3.1-8B".into(),
                    revision: "abc1234def".into(),
                    kind: crate::spec::HfStageKind::Model,
                }),
            }],
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");

    assert!(
        script.contains("scratch_host_path_for '/scratch/models/user'\"'\"'s llama' hf_stage_to"),
        "hf stage-in destination should use scratch host mapping; got:\n{script}"
    );
    assert!(
        script.contains("stage_copy_path \"$HF_STAGE_TARGET\"/. \"$hf_stage_to\" copy"),
        "hf stage-in should copy into the resolved destination; got:\n{script}"
    );
    assert!(
        !script.contains(
            "stage_copy_path \"$HF_STAGE_TARGET\"/. '/scratch/models/user'\\''s llama' copy"
        ),
        "hf stage-in should not copy to the literal scratch container path"
    );
}

#[test]
fn render_scratch_without_staging_defines_cleanup_helpers() {
    let plan = RuntimePlan {
        name: "scratch-only".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            scratch: Some(ScratchConfig {
                scope: crate::spec::ScratchScope::Shared,
                base: "/scratch/jobs".into(),
                mount: "/scratch".into(),
                cleanup: ScratchCleanupPolicy::Always,
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("init_scratch()"));
    assert!(script.contains("cleanup_scratch()"));
    assert!(script.contains("cleanup_scratch \"$code\" || true"));
}

#[test]
fn render_host_runtime_exposes_host_scratch_path_to_service_env() {
    let mut service = runtime_service();
    service.source = crate::planner::ImageSource::Host;
    service.runtime_image = PathBuf::new();
    let plan = RuntimePlan {
        name: "host-scratch".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            scratch: Some(ScratchConfig {
                scope: crate::spec::ScratchScope::Shared,
                base: "/scratch/jobs".into(),
                mount: "/work".into(),
                cleanup: ScratchCleanupPolicy::Always,
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("HPC_COMPOSE_SCRATCH_DIR=$SCRATCH_HOST_PATH"));
    assert!(!script.contains("HPC_COMPOSE_SCRATCH_DIR=$SCRATCH_CONTAINER_PATH"));
    assert!(script.contains("local -a runtime_cmd=(\"${service_cmd[@]+\"${service_cmd[@]}\"}\")"));
}

#[test]
fn render_host_backend_launch_marker_does_not_mention_a_container() {
    let mut service = runtime_service();
    service.source = crate::planner::ImageSource::Host;
    service.runtime_image = PathBuf::new();
    let plan = RuntimePlan {
        name: "host-marker".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("service %s: command starting via srun\\n"));
    assert!(!script.contains("container starting via srun"));
    assert!(!script.contains("image extract"));
}

#[test]
fn render_exposes_job_dir_pointing_at_the_real_path_per_backend() {
    // Host backend: no bind mount exists at /hpc-compose/job, so services must be
    // pointed at the real on-node job directory ($JOB_TMP) instead.
    let mut host_service = runtime_service();
    host_service.source = crate::planner::ImageSource::Host;
    host_service.runtime_image = PathBuf::new();
    let host_plan = RuntimePlan {
        name: "job-dir-host".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![host_service],
    };
    let host_script = render_script(&host_plan).expect("host script");
    assert!(host_script.contains("launch_env+=(\"HPC_COMPOSE_JOB_DIR=$JOB_TMP\")"));
    assert!(!host_script.contains("HPC_COMPOSE_JOB_DIR=/hpc-compose/job"));

    // Container backends bind-mount $JOB_TMP at /hpc-compose/job, so that is the
    // path services see.
    let container_plan = RuntimePlan {
        name: "job-dir-container".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Pyxis,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };
    let container_script = render_script(&container_plan).expect("container script");
    assert!(container_script.contains("launch_env+=(\"HPC_COMPOSE_JOB_DIR=/hpc-compose/job\")"));
    assert!(!container_script.contains("HPC_COMPOSE_JOB_DIR=$JOB_TMP"));
}

#[test]
fn render_service_scratch_disabled_resolves_to_runtime_disabled_flag() {
    let mut plan = RuntimePlan {
        name: "scratch-disabled".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            scratch: Some(ScratchConfig {
                scope: crate::spec::ScratchScope::Shared,
                base: "/scratch/jobs".into(),
                mount: "/scratch".into(),
                cleanup: ScratchCleanupPolicy::Always,
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("  local scratch_enabled=1\n"));

    plan.ordered_services[0].slurm.scratch = Some(ServiceScratchConfig {
        enabled: Some(false),
    });
    let script = render_script(&plan).expect("script");
    assert!(script.contains("  local scratch_enabled=0\n"));
    assert!(script.contains("HPC_COMPOSE_SERVICE_SCRATCH_ENABLED=\"$scratch_enabled\""));

    plan.ordered_services[0].slurm.scratch = Some(ServiceScratchConfig {
        enabled: Some(true),
    });
    plan.slurm.scratch = None;
    let script = render_script(&plan).expect("script");
    assert!(script.contains("  local scratch_enabled=0\n"));
}

#[test]
fn render_node_local_multi_node_scratch_initializes_every_node() {
    let plan = RuntimePlan {
        name: "node-local-scratch".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            scratch: Some(ScratchConfig {
                scope: crate::spec::ScratchScope::NodeLocal,
                base: "/scratch/jobs".into(),
                mount: "/scratch".into(),
                cleanup: ScratchCleanupPolicy::Always,
            }),
            stage_in: vec![StageInConfig {
                from: Some("/shared/input".into()),
                to: "/scratch/input".into(),
                mode: StageMode::Copy,
                hf: None,
            }],
            stage_out: vec![StageOutConfig {
                from: "/scratch/output".into(),
                to: "/shared/output".into(),
                when: StageOutWhen::Always,
                mode: StageMode::Copy,
            }],
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("SCRATCH_SCOPE='node_local'"));
    assert!(script.contains(
            "srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 bash -lc \"$command\" bash \"$owned_scratch_path\""
        ));
    assert!(script.contains(
            "srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 bash \"$stage_in_node_script\" \"$SCRATCH_CONTAINER_PATH\" \"$SCRATCH_HOST_PATH\""
        ));
    assert!(script.contains(
            "srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 bash \"$stage_out_node_script\" \"$exit_code\" \"$SCRATCH_CONTAINER_PATH\" \"$SCRATCH_HOST_PATH\""
        ));

    for (name, expected_count) in [
        ("scratch_host_path_for", 3),
        ("stage_copy_path", 3),
        ("stage_in_paths_on_current_node", 2),
        ("stage_out_paths_on_current_node", 2),
    ] {
        let definitions = shell_function_definitions(&script, name);
        assert_eq!(
            definitions.len(),
            expected_count,
            "unexpected {name} definition count"
        );
        for definition in &definitions[1..] {
            assert_eq!(
                *definition, definitions[0],
                "{name} differs between the supervisor and node scripts"
            );
        }
    }
}

#[test]
fn shell_form_uses_sh_lc() {
    let argv = execution_argv(&ExecutionSpec::Shell("echo hi".into()), None);
    assert_eq!(argv, vec!["/bin/sh", "-lc", "echo hi"]);
}

#[test]
fn image_default_services_enable_container_entrypoint() {
    let service = RuntimeService {
        read_only: false,
        name: "redis".into(),
        runtime_image: PathBuf::from("/shared/cache/redis.sqsh"),
        execution: ExecutionSpec::ImageDefault,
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
        prepare: None,
        source: crate::planner::ImageSource::LocalSqsh(PathBuf::from("/shared/cache/redis.sqsh")),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("'--container-entrypoint'"));
}

#[test]
fn render_covers_optional_slurm_fields_and_setup_lines() {
    let service = RuntimeService {
        read_only: false,
        name: "logger".into(),
        wrap: None,
        runtime_image: PathBuf::from("/shared/cache/logger.sqsh"),
        execution: ExecutionSpec::Shell("echo ready".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        depends_on: Vec::new(),
        readiness: Some(ReadinessSpec::Log {
            pattern: "ready".into(),
            timeout: None,
        }),
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig {
            cpus_per_task: Some(3),
            gpus: Some(2),
            gres: None,
            extra_srun_args: vec!["--mpi=none".into()],
            failure_policy: None,
            ..ServiceSlurmConfig::default()
        },
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            partition: Some("gpu".into()),
            account: Some("proj".into()),
            qos: Some("normal".into()),
            reservation: Some("maint_2026".into()),
            licenses: Some("ansys:2,comsol:1".into()),
            time: Some("01:00:00".into()),
            cpus_per_task: Some(8),
            mem: Some("32G".into()),
            gres: Some("gpu:a100:1".into()),
            constraint: Some("a100".into()),
            output: Some("job.out".into()),
            error: Some("job.err".into()),
            chdir: Some("/work".into()),
            requeue: Some(true),
            setup: vec!["module load enroot".into()],
            submit_args: vec!["--mail-type=END".into()],
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };
    let script = render_script(&plan).expect("script");
    for expected in [
        "#SBATCH --partition=gpu",
        "#SBATCH --account=proj",
        "#SBATCH --qos=normal",
        "#SBATCH --reservation=maint_2026",
        "#SBATCH --licenses=ansys:2,comsol:1",
        "#SBATCH --time=01:00:00",
        "#SBATCH --cpus-per-task=8",
        "#SBATCH --mem=32G",
        "#SBATCH --gres=gpu:a100:1",
        "#SBATCH --constraint=a100",
        "#SBATCH --output=job.out",
        "#SBATCH --error=job.err",
        "#SBATCH --chdir=/work",
        "#SBATCH --requeue",
        "#SBATCH --mail-type=END",
        "module load enroot",
        "wait_for_log",
        "--mpi=none",
        "--gpus=2",
    ] {
        assert!(script.contains(expected), "missing {expected}");
    }
    let time_pos = script.find("#SBATCH --time=01:00:00").expect("time");
    let strict_pos = script.find("set -euo pipefail").expect("strict mode");
    assert!(
        time_pos < strict_pos,
        "SBATCH header must precede shell commands"
    );
}

fn signal_plan(slurm: SlurmConfig) -> RuntimePlan {
    RuntimePlan {
        name: "preempt".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm,
        ordered_services: vec![runtime_service()],
    }
}

#[test]
fn render_requeue_false_emits_no_requeue_directive() {
    let script = render_script(&signal_plan(SlurmConfig {
        requeue: Some(false),
        ..SlurmConfig::default()
    }))
    .expect("script");
    assert!(script.contains("#SBATCH --no-requeue"));
    assert!(!script.contains("#SBATCH --requeue\n"));
}

#[test]
fn render_signal_step_mode_omits_batch_prefix_and_installs_no_trap() {
    let script = render_script(&signal_plan(SlurmConfig {
        signal: Some(SignalConfig {
            name: SignalName::Usr1,
            at: crate::spec::SpecDuration(60),
            shell: SignalShellTarget::Step,
        }),
        ..SlurmConfig::default()
    }))
    .expect("script");
    // Step delivery reaches the job step directly: no B: prefix, no trap/fn.
    assert!(script.contains("#SBATCH --signal=USR1@60"));
    assert!(!script.contains("B:USR1"));
    assert!(!script.contains("forward_configured_signal"));
}

#[test]
fn render_signal_batch_mode_adds_b_prefix_and_forwarding_trap() {
    let script = render_script(&signal_plan(SlurmConfig {
        signal: Some(SignalConfig {
            name: SignalName::Usr1,
            at: crate::spec::SpecDuration(120),
            shell: SignalShellTarget::Batch,
        }),
        ..SlurmConfig::default()
    }))
    .expect("script");
    assert!(script.contains("#SBATCH --signal=B:USR1@120"));
    // A non-exiting forwarding fn plus a trap that relays USR1 to services.
    assert!(script.contains("forward_configured_signal() {"));
    assert!(script.contains("kill -s \"$sig\" \"$pid\""));
    assert!(script.contains("trap 'forward_configured_signal USR1' USR1"));
    // The forwarding trap must not exit or set RECEIVED_SIGNAL (job keeps running).
    assert!(!script.contains("forward_configured_signal USR1; exit"));
}

#[test]
fn render_signal_batch_mode_skips_extra_trap_for_int_and_term() {
    let script = render_script(&signal_plan(SlurmConfig {
        signal: Some(SignalConfig {
            name: SignalName::Term,
            at: crate::spec::SpecDuration(90),
            shell: SignalShellTarget::Batch,
        }),
        ..SlurmConfig::default()
    }))
    .expect("script");
    assert!(script.contains("#SBATCH --signal=B:TERM@90"));
    // The existing TERM teardown trap handles graceful shutdown; no extra fn/trap.
    assert!(!script.contains("forward_configured_signal"));
    assert_eq!(
        script.matches("' TERM\n").count(),
        1,
        "only the existing teardown TERM trap should be installed"
    );
}

#[test]
fn render_omits_signal_and_requeue_directives_when_unset() {
    let script = render_script(&signal_plan(SlurmConfig::default())).expect("script");
    assert!(!script.contains("#SBATCH --requeue"));
    assert!(!script.contains("#SBATCH --no-requeue"));
    assert!(!script.contains("#SBATCH --signal"));
    assert!(!script.contains("forward_configured_signal"));
}

#[test]
fn render_gres_takes_precedence_over_gpus_at_allocation_and_service_levels() {
    let service = RuntimeService {
        read_only: false,
        name: "trainer".into(),
        wrap: None,
        runtime_image: PathBuf::from("/shared/cache/trainer.sqsh"),
        execution: ExecutionSpec::Exec(vec!["python".into(), "train.py".into()]),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig {
            gpus: Some(8),
            gres: Some("gpu:h100:4".into()),
            ..ServiceSlurmConfig::default()
        },
        prepare: None,
        source: crate::planner::ImageSource::LocalSqsh(PathBuf::from("/shared/cache/trainer.sqsh")),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            gpus: Some(8),
            gres: Some("gpu:h100:4".into()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("#SBATCH --gres=gpu:h100:4"));
    assert!(!script.contains("#SBATCH --gpus=8"));

    let args = display_srun_command(&plan.ordered_services[0]);
    assert!(args.contains(&"--gres=gpu:h100:4".to_string()));
    assert!(!args.contains(&"--gpus=8".to_string()));
}

#[test]
fn render_combines_non_gpu_gres_with_gpus_at_allocation_and_service_levels() {
    let mut service = runtime_service();
    service.slurm = ServiceSlurmConfig {
        gpus: Some(2),
        gres: Some("bandwidth:lustre:100".into()),
        ..ServiceSlurmConfig::default()
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            gpus: Some(2),
            gres: Some("bandwidth:lustre:100".into()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("#SBATCH --gres=bandwidth:lustre:100"));
    assert!(script.contains("#SBATCH --gpus=2"));

    let args = display_srun_command(&plan.ordered_services[0]);
    assert!(args.contains(&"--gres=bandwidth:lustre:100".to_string()));
    assert!(args.contains(&"--gpus=2".to_string()));
}

#[test]
fn render_gres_precedence_preserves_gpu_subresource_directives() {
    let mut service = runtime_service();
    service.name = "trainer".into();
    service.slurm = ServiceSlurmConfig {
        gpus: Some(8),
        gres: Some("gpu:h100:4".into()),
        gpus_per_node: Some(2),
        gpus_per_task: Some(1),
        ..ServiceSlurmConfig::default()
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            gpus: Some(8),
            gres: Some("gpu:h100:4".into()),
            gpus_per_node: Some(2),
            gpus_per_task: Some(1),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    for expected in [
        "#SBATCH --gres=gpu:h100:4",
        "#SBATCH --gpus-per-node=2",
        "#SBATCH --gpus-per-task=1",
    ] {
        assert!(script.contains(expected), "missing {expected}");
    }
    assert!(!script.contains("#SBATCH --gpus=8"));

    let args = display_srun_command(&plan.ordered_services[0]);
    assert!(args.contains(&"--gres=gpu:h100:4".to_string()));
    assert!(args.contains(&"--gpus-per-node=2".to_string()));
    assert!(args.contains(&"--gpus-per-task=1".to_string()));
    assert!(!args.contains(&"--gpus=8".to_string()));
}

#[test]
fn display_srun_command_shows_partition_indices_and_excludes() {
    let mut service = runtime_service();
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Partitioned,
        nodes: 3,
        ntasks: Some(3),
        ntasks_per_node: None,
        pin_to_primary_node: false,
        node_indices: Some(vec![2, 4, 5]),
        exclude_indices: vec![3, 6],
        allow_overlap: false,
    };

    let display = display_srun_command(&service);
    assert!(display.contains(&"--nodelist=<allocation-indices:2,4,5>".to_string()));
    assert!(display.contains(&"--exclude=<allocation-indices:3,6>".to_string()));

    let actual = build_srun_command(&service);
    assert!(
        actual
            .iter()
            .all(|arg| !arg.contains("<allocation-indices:"))
    );
}

#[test]
fn render_emits_host_and_container_hook_lifecycle() {
    let mut service = runtime_service();
    service.name = "trainer".into();
    service.slurm.prologue = Some(ServiceHookSpec {
        context: ServiceHookContext::Host,
        script: "echo host-prologue \"$HPC_COMPOSE_SERVICE_NAME\"".into(),
    });
    service.slurm.epilogue = Some(ServiceHookSpec {
        context: ServiceHookContext::Container,
        script: "echo container-epilogue \"$HPC_COMPOSE_SERVICE_EXIT_CODE\"".into(),
    });
    let plan = RuntimePlan {
        name: "hooks".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("HOOKS_DIR=\"$JOB_TMP/hooks\""));
    assert!(script.contains("trainer.host-prologue.sh"));
    assert!(script.contains("trainer.container-epilogue.sh"));
    assert!(script.contains("trainer.container-wrapper.sh"));
    assert!(script.contains("run_host_hook \"$host_prologue_script\""));
    assert!(script.contains("service_cmd=(\"/bin/sh\" \"$container_wrapper\""));
    assert!(script.contains("HPC_COMPOSE_SERVICE_LOG=/hpc-compose/job/logs/trainer.log"));
    assert!(script.contains(">>\"$logfile\" 2>&1\n"));
    assert!(script.contains("    ) &"));
}

#[test]
fn readiness_and_argv_helpers_cover_remaining_branches() {
    let mut out = String::new();
    let sleep_service = RuntimeService {
        read_only: false,
        name: "sleepy".into(),
        runtime_image: PathBuf::from("/tmp/sleepy.sqsh"),
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: Some(ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(3),
        }),
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    render_readiness_wait(&mut out, &sleep_service);
    assert!(out.contains("wait_for_sleep \"$pid\" \"$name\" 3"));

    let mut out = String::new();
    let tcp_default_service = RuntimeService {
        readiness: Some(ReadinessSpec::Tcp {
            host: None,
            port: 9000,
            timeout: None,
        }),
        ..sleep_service.clone()
    };
    render_readiness_wait(&mut out, &tcp_default_service);
    assert!(out.contains("'127.0.0.1' 9000 60"));

    let mut out = String::new();
    let http_service = RuntimeService {
        readiness: Some(ReadinessSpec::Http {
            url: "http://127.0.0.1:8080/health".into(),
            status_code: 200,
            timeout: Some(crate::spec::SpecDuration(30)),
        }),
        ..sleep_service.clone()
    };
    render_readiness_wait(&mut out, &http_service);
    assert!(out.contains("wait_for_http"));
    assert!(out.contains("'http://127.0.0.1:8080/health'"));
    assert!(out.contains("200 30"));

    let mut out = String::new();
    let http_default_service = RuntimeService {
        readiness: Some(ReadinessSpec::Http {
            url: "http://localhost:5000/ready".into(),
            status_code: 200,
            timeout: None,
        }),
        ..sleep_service.clone()
    };
    render_readiness_wait(&mut out, &http_default_service);
    assert!(out.contains("200 60"));

    assert_eq!(
        execution_argv(&ExecutionSpec::ImageDefault, None),
        Vec::<String>::new()
    );
    assert_eq!(
        execution_argv(&ExecutionSpec::Exec(vec!["python".into()]), None),
        vec!["python".to_string()]
    );
    assert_eq!(
        execution_argv(&ExecutionSpec::Shell("echo hi".into()), Some("/work"))[2],
        "cd \"$1\" && shift && exec /bin/sh -lc \"$1\""
    );
}

#[test]
fn readiness_render_matrix_preserves_exact_wait_function_bytes() {
    let mut service = runtime_service();
    service.name = "api worker".into();
    let cases = [
        (
            None,
            concat!(
                "wait_until_api_x20_worker_ready() {\n",
                "  local pid=$1\n",
                "  local name=$2\n",
                "  :\n",
                "}\n",
            ),
        ),
        (
            Some(ReadinessSpec::Sleep {
                duration: crate::spec::SpecDuration(5),
            }),
            concat!(
                "wait_until_api_x20_worker_ready() {\n",
                "  local pid=$1\n",
                "  local name=$2\n",
                "  wait_for_sleep \"$pid\" \"$name\" 5\n",
                "}\n",
            ),
        ),
        (
            Some(ReadinessSpec::Tcp {
                host: None,
                port: 7001,
                timeout: None,
            }),
            concat!(
                "wait_until_api_x20_worker_ready() {\n",
                "  local pid=$1\n",
                "  local name=$2\n",
                "  wait_for_tcp \"$pid\" \"$name\" '127.0.0.1' 7001 60\n",
                "}\n",
            ),
        ),
        (
            Some(ReadinessSpec::Tcp {
                host: Some("node '02'".into()),
                port: 7002,
                timeout: Some(crate::spec::SpecDuration(17)),
            }),
            concat!(
                "wait_until_api_x20_worker_ready() {\n",
                "  local pid=$1\n",
                "  local name=$2\n",
                "  wait_for_tcp \"$pid\" \"$name\" 'node '\"'\"'02'\"'\"'' 7002 17\n",
                "}\n",
            ),
        ),
        (
            Some(ReadinessSpec::Log {
                pattern: "ready 'now'".into(),
                timeout: None,
            }),
            concat!(
                "wait_until_api_x20_worker_ready() {\n",
                "  local pid=$1\n",
                "  local name=$2\n",
                "  wait_for_log \"$pid\" \"$name\" \"$LOG_DIR/api_x20_worker.log\" 'ready '\"'\"'now'\"'\"'' 60\n",
                "}\n",
            ),
        ),
        (
            Some(ReadinessSpec::Http {
                url: "https://node.test/health?message=it'works".into(),
                status_code: 204,
                timeout: Some(crate::spec::SpecDuration(23)),
            }),
            concat!(
                "wait_until_api_x20_worker_ready() {\n",
                "  local pid=$1\n",
                "  local name=$2\n",
                "  wait_for_http \"$pid\" \"$name\" 'https://node.test/health?message=it'\"'\"'works' 204 23\n",
                "}\n",
            ),
        ),
    ];

    for (readiness, expected) in cases {
        service.readiness = readiness;
        let mut rendered = String::new();
        render_readiness_wait(&mut rendered, &service);
        assert_eq!(rendered, expected);
    }
}

#[test]
fn build_srun_command_and_string_helpers_cover_remaining_cases() {
    let service = RuntimeService {
        read_only: false,
        name: "redis/service".into(),
        wrap: None,
        runtime_image: PathBuf::from("/shared/cache/redis.sqsh"),
        execution: ExecutionSpec::ImageDefault,
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig {
            cpus_per_task: Some(2),
            gpus: None,
            gres: Some("gpu:1".into()),
            extra_srun_args: vec!["--network=site".into()],
            failure_policy: None,
            ..ServiceSlurmConfig::default()
        },
        prepare: None,
        source: crate::planner::ImageSource::LocalSqsh(PathBuf::from("/shared/cache/redis.sqsh")),
    };
    let args = build_srun_command(&service);
    assert!(args.contains(&"--container-entrypoint".to_string()));
    assert!(args.contains(&"--job-name=hpc-compose:redis_x2f_service".to_string()));
    assert!(args.contains(&"--cpus-per-task=2".to_string()));
    assert!(args.contains(&"--gres=gpu:1".to_string()));
    assert!(args.contains(&"--network=site".to_string()));

    assert_eq!(
        bash_array_literal(&["a".into(), "b c".into()]),
        "('a' 'b c')"
    );
    assert_eq!(service_token("redis/service"), "redis_x2f_service");
    assert_eq!(service_token("redis_service"), "redis_x5f_service");
    assert_eq!(
        service_step_name("redis/service"),
        "hpc-compose:redis_x2f_service"
    );
    assert_eq!(shell_quote(""), "''");
    assert_eq!(shell_quote("a'b"), "'a'\"'\"'b'");
}

#[test]
fn rendered_service_identity_and_runtime_state_labels_are_stable() {
    let mut primary = runtime_service();
    primary.name = "api.worker-1".into();
    primary.failure_policy.mode = ServiceFailureMode::FailJob;
    primary.placement.mode = ServicePlacementMode::PrimaryNode;

    let mut distributed = runtime_service();
    distributed.name = "distributed".into();
    distributed.failure_policy.mode = ServiceFailureMode::Ignore;
    distributed.placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: Some(2),
        ..ServicePlacement::default()
    };

    let mut partitioned = runtime_service();
    partitioned.name = "partitioned".into();
    partitioned.failure_policy.mode = ServiceFailureMode::RestartOnFailure;
    partitioned.placement = ServicePlacement {
        mode: ServicePlacementMode::Partitioned,
        nodes: 1,
        ntasks: Some(1),
        node_indices: Some(vec![1]),
        ..ServicePlacement::default()
    };

    let plan = RuntimePlan {
        name: "identity-labels".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        ordered_services: vec![primary, distributed, partitioned],
    };
    let script = render_script(&plan).expect("script");

    assert_eq!(service_token("api.worker-1"), "api_x2e_worker_x2d_1");
    assert_eq!(
        service_step_name("api.worker-1"),
        "hpc-compose:api_x2e_worker_x2d_1"
    );
    assert!(script.contains("launch_api_x2e_worker_x2d_1()"));
    assert!(script.contains("'--job-name=hpc-compose:api_x2e_worker_x2d_1'"));

    assert_eq!(ServiceFailureMode::FailJob.label(), "fail_job");
    assert_eq!(ServiceFailureMode::Ignore.label(), "ignore");
    assert_eq!(
        ServiceFailureMode::RestartOnFailure.label(),
        "restart_on_failure"
    );
    assert_eq!(ServicePlacementMode::PrimaryNode.label(), "primary_node");
    assert_eq!(ServicePlacementMode::Distributed.label(), "distributed");
    assert_eq!(ServicePlacementMode::Partitioned.label(), "partitioned");

    let registration_lines = script
        .lines()
        .filter(|line| line.trim_start().starts_with("register_service "))
        .collect::<Vec<_>>();
    assert_eq!(registration_lines.len(), 3);
    let primary_registration = registration_lines
        .iter()
        .find(|line| line.contains("register_service 'api.worker-1' "))
        .expect("punctuated service registration");
    assert!(
        primary_registration
            .contains("\"$pid\" 'hpc-compose:api_x2e_worker_x2d_1' \"$logfile\" 'fail_job'")
    );
    assert!(primary_registration.contains("'primary_node' 1"));

    let distributed_registration = registration_lines
        .iter()
        .find(|line| line.contains("register_service 'distributed' "))
        .expect("distributed service registration");
    assert!(distributed_registration.contains("\"$logfile\" 'ignore'"));
    assert!(distributed_registration.contains("'distributed' 2"));

    let partitioned_registration = registration_lines
        .iter()
        .find(|line| line.contains("register_service 'partitioned' "))
        .expect("partitioned service registration");
    assert!(partitioned_registration.contains("\"$logfile\" 'restart_on_failure'"));
    assert!(partitioned_registration.contains("'partitioned' 1"));
}

#[test]
fn render_mpi_service_emits_srun_flag_hostfile_and_env_passthrough() {
    let mut service = runtime_service();
    service.name = "mpi".into();
    service.slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmix").expect("mpi type"),
        profile: Some(MpiProfile::Openmpi),
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(4),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };
    let plan = RuntimePlan {
        name: "mpi-demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service.clone()],
    };

    let args = build_srun_command(&service);
    assert!(args.contains(&"--mpi=pmix".to_string()));
    let container_env = args
        .iter()
        .find(|arg| arg.starts_with("--container-env="))
        .expect("container env");
    assert!(container_env.contains("HPC_COMPOSE_MPI_HOSTFILE"));
    assert!(container_env.contains("HPC_COMPOSE_MPI_IMPLEMENTATION"));
    assert!(container_env.contains("HPC_COMPOSE_MPI_PROFILE"));
    assert!(container_env.contains("HPC_COMPOSE_MPI_TYPE"));
    assert!(container_env.contains("PMIX_RANK"));
    assert!(container_env.contains("PMI_RANK"));
    assert!(container_env.contains("SLURM_PROCID"));

    let script = render_script(&plan).expect("script");
    assert!(script.contains("MPI_HOSTFILE_DIR=\"$ALLOCATION_DIR/mpi-hostfiles\""));
    assert!(script.contains("write_mpi_hostfile()"));
    assert!(script.contains("local mpi_hostfile=\"$MPI_HOSTFILE_DIR/mpi.hostfile\""));
    assert!(script.contains("write_mpi_hostfile \"$mpi_hostfile\" \"$service_nodelist\" '4'"));
    assert!(script.contains("launch_env+=(\"HPC_COMPOSE_MPI_HOSTFILE=$visible_mpi_hostfile\")"));
    assert!(script.contains("launch_env+=(\"HPC_COMPOSE_MPI_TYPE=$mpi_type\")"));
    assert!(script.contains("HPC_COMPOSE_MPI_PROFILE=openmpi"));
    assert!(script.contains("HPC_COMPOSE_MPI_IMPLEMENTATION=openmpi"));
}

#[test]
fn distributed_env_derives_nproc_from_overrides_gpu_and_tasks() {
    let mut service = runtime_service();
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(3),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };
    let slurm = SlurmConfig::default();

    service.slurm.gres = Some("gpu:a100:4".into());
    assert_eq!(derive_nproc_per_node(&service, &slurm), 4);

    service.slurm.gres = None;
    service.slurm.gpus = Some(8);
    assert_eq!(derive_nproc_per_node(&service, &slurm), 4);

    service.slurm.gpus = None;
    assert_eq!(derive_nproc_per_node(&service, &slurm), 3);

    service
        .environment
        .push(("HPC_COMPOSE_DIST_NPROC_PER_NODE".into(), "6".into()));
    service.slurm.gpus_per_node = Some(4);
    assert_eq!(derive_nproc_per_node(&service, &slurm), 6);

    assert_eq!(gres_gpu_count("gpu:tesla:8"), Some(8));
    assert_eq!(gres_gpu_count("gres/gpu:h100:2"), Some(2));
    assert_eq!(gres_gpu_count("GPU:a100:2,gpu:h100:3"), Some(5));
    assert_eq!(gres_gpu_count("gpu"), Some(1));
    assert_eq!(gres_gpu_count("cpu:4"), None);
    assert_eq!(gres_gpu_count("mygpu:4"), None);
}

#[test]
fn runtime_gpu_auto_uses_exact_case_insensitive_gres_names() {
    let mut service = runtime_service();
    let runtime = RuntimeConfig::default();

    service.slurm.gres = Some("GPU:a100:1".into());
    assert!(service_needs_nv(&service, &runtime, false));

    service.slurm.gres = Some("mygpu:1".into());
    assert!(!service_needs_nv(&service, &runtime, false));
}

#[test]
fn render_distributed_service_emits_helpers_and_profile_env() {
    let mut service = runtime_service();
    service.name = "trainer".into();
    service.environment = vec![("NCCL_DEBUG".into(), "INFO".into())];
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(1),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };
    service.slurm.gpus_per_node = Some(4);
    let profile = ClusterProfile {
        schema_version: 1,
        generated_at_unix: None,
        slurm_version: None,
        mpi_types: Vec::new(),
        mpi_installations: Vec::new(),
        partitions: Vec::new(),
        qos: Vec::new(),
        gpu_models: Vec::new(),
        runtimes: RuntimeAvailability::default(),
        shared_cache_paths: Vec::new(),
        distributed: DistributedProfile {
            rdzv_port: None,
            rdzv_port_base: Some(31_000),
            rdzv_port_span: Some(17),
            env: BTreeMap::from([
                ("FI_PROVIDER".into(), "efa".into()),
                ("NCCL_DEBUG".into(), "WARN".into()),
                ("UCX_TLS".into(), "rc,cuda_copy,cuda_ipc".into()),
            ]),
        },
        ..ClusterProfile::default()
    };
    let plan = RuntimePlan {
        name: "dist-demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service.clone()],
    };

    let script = render_script_with_options(
        &plan,
        &RenderOptions {
            cluster_profile: Some(profile.clone()),
            runtime_root: None,
            ..RenderOptions::default()
        },
    )
    .expect("script");
    assert!(script.contains("DIST_HOSTFILE_DIR=\"$ALLOCATION_DIR/distributed-hostfiles\""));
    assert!(script.contains("local dist_nproc_per_node=4"));
    assert!(script.contains("hpc_compose_dist_port '' 31000 17 0"));
    assert!(
        script.contains("HPC_COMPOSE_DIST_RDZV_ENDPOINT=$service_primary_node:$dist_master_port")
    );
    assert!(script.contains(
        "write_mpi_hostfile \"$dist_hostfile\" \"$service_nodelist\" \"$dist_nproc_per_node\""
    ));
    assert!(script.contains("export HPC_COMPOSE_DIST_NODE_RANK="));
    assert!(script.contains("FI_PROVIDER=efa"));
    assert!(script.contains("UCX_TLS=rc,cuda_copy,cuda_ipc"));
    assert!(!script.contains("NCCL_DEBUG=WARN"));

    let srun_args = build_srun_command_for_backend(&service, crate::spec::RuntimeBackend::Pyxis);
    let container_env = srun_args
        .iter()
        .find(|arg| arg.starts_with("--container-env="))
        .expect("container env");
    assert!(container_env.contains("SLURM_LOCALID"));
    assert!(container_env.contains("SLURM_NODEID"));
    assert!(container_env.contains("SLURM_PROCID"));

    let env_names = distributed_environment_names_for_service(&service, Some(&profile));
    assert!(env_names.contains(&"HPC_COMPOSE_DIST_WORLD_SIZE".to_string()));
    assert!(env_names.contains(&"FI_PROVIDER".to_string()));
    assert!(env_names.contains(&"UCX_TLS".to_string()));
    assert!(!env_names.contains(&"NCCL_DEBUG".to_string()));
}

#[test]
fn distributed_rendezvous_profile_values_preserve_rendered_shell_bytes() {
    let mut service = runtime_service();
    service.name = "trainer".into();
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(1),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };
    let plan = RuntimePlan {
        name: "dist-rendezvous-contract".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };
    let cases = [
        (None, "hpc_compose_dist_port '' 29500 1000 0"),
        (
            Some(DistributedProfile {
                rdzv_port: Some(31_337),
                ..DistributedProfile::default()
            }),
            "hpc_compose_dist_port '31337' 29500 1000 0",
        ),
        (
            Some(DistributedProfile {
                rdzv_port_base: Some(31_000),
                ..DistributedProfile::default()
            }),
            "hpc_compose_dist_port '' 31000 1000 0",
        ),
        (
            Some(DistributedProfile {
                rdzv_port_span: Some(17),
                ..DistributedProfile::default()
            }),
            "hpc_compose_dist_port '' 29500 17 0",
        ),
        (
            Some(DistributedProfile {
                rdzv_port_base: Some(32_000),
                rdzv_port_span: Some(23),
                ..DistributedProfile::default()
            }),
            "hpc_compose_dist_port '' 32000 23 0",
        ),
    ];

    for (distributed, expected_call) in cases {
        let profile = distributed.map(|distributed| ClusterProfile {
            distributed,
            ..ClusterProfile::default()
        });
        let script = render_script_with_options(
            &plan,
            &RenderOptions {
                cluster_profile: profile,
                ..RenderOptions::default()
            },
        )
        .expect("script");
        assert!(script.contains(expected_call), "missing {expected_call:?}");
        assert!(script.contains("  local base=${2:-29500}\n"));
        assert!(script.contains("  local span=${3:-1000}\n"));
        assert!(
            script.contains("  launch_env+=(\"HPC_COMPOSE_DIST_MASTER_PORT=$dist_master_port\")\n")
        );
        assert!(script.contains(
            "  launch_env+=(\"HPC_COMPOSE_DIST_RDZV_ENDPOINT=$service_primary_node:$dist_master_port\")\n"
        ));
    }
}

#[test]
fn render_image_default_distributed_service_uses_task_prolog_for_rank_helpers() {
    let mut service = runtime_service();
    service.name = "default-entrypoint".into();
    service.execution = ExecutionSpec::ImageDefault;
    service.working_dir = None;
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(2),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };
    let plan = RuntimePlan {
        name: "dist-default".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("default_x2d_entrypoint.dist-rank-prolog.sh"));
    assert!(script.contains("srun_cmd+=(\"--task-prolog=$dist_rank_task_prolog\")"));
    assert!(script.contains("export HPC_COMPOSE_DIST_NODE_RANK="));
    assert!(script.contains("export HPC_COMPOSE_DIST_LOCAL_RANK="));
    assert!(script.contains("export HPC_COMPOSE_DIST_GLOBAL_RANK="));
    assert!(script.contains("'--container-entrypoint'"));
}

#[test]
fn render_multi_node_script_emits_allocation_metadata_and_geometry() {
    let mut helper = runtime_service();
    helper.name = "bootstrap".into();
    helper.readiness = Some(ReadinessSpec::Log {
        pattern: "ready".into(),
        timeout: Some(crate::spec::SpecDuration(5)),
    });
    helper.placement = ServicePlacement {
        mode: ServicePlacementMode::PrimaryNode,
        nodes: 1,
        ntasks: Some(1),
        ntasks_per_node: None,
        pin_to_primary_node: true,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: true,
    };

    let mut distributed = runtime_service();
    distributed.name = "trainer".into();
    distributed.readiness = Some(ReadinessSpec::Sleep {
        duration: crate::spec::SpecDuration(1),
    });
    distributed.placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(4),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };

    let plan = RuntimePlan {
        name: "multi-node".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            ntasks_per_node: Some(4),
            ..SlurmConfig::default()
        },
        ordered_services: vec![helper.clone(), distributed.clone()],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("#SBATCH --nodes=2"));
    assert!(script.contains("#SBATCH --ntasks-per-node=4"));
    assert!(script.contains("PRIMARY_NODE_FILE=\"$ALLOCATION_DIR/primary_node\""));
    assert!(script.contains("NODELIST_FILE=\"$ALLOCATION_DIR/nodes.txt\""));
    assert!(script.contains("SERVICE_ALLOCATION_DIR=\"/hpc-compose/job/allocation\""));
    assert!(script.contains("HPC_COMPOSE_NODELIST_FILE=\"$SERVICE_ALLOCATION_DIR/nodes.txt\""));
    assert!(script.contains("scontrol show hostnames \"$SLURM_JOB_NODELIST\""));
    assert!(
        display_srun_command(&helper)
            .iter()
            .any(|arg| arg == "--nodelist=$HPC_COMPOSE_PRIMARY_NODE")
    );
    assert!(
        !display_srun_command(&distributed)
            .iter()
            .any(|arg| arg.starts_with("--nodelist="))
    );
}

#[test]
fn rendered_single_node_script_derives_allocation_metadata_without_scontrol() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_fake_runtime_srun(tmpdir.path());
    fs::remove_file(tmpdir.path().join("scontrol")).expect("remove scontrol");

    let plan = RuntimePlan {
        name: "single-node".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            execution: ExecutionSpec::Shell("echo single-node".into()),
            environment: Vec::new(),
            working_dir: None,
            readiness: None,
            ..runtime_service()
        }],
    };
    let script = render_script(&plan).expect("script");
    let script_path = tmpdir.path().join("single-node.sbatch");
    write_executable(&script_path, &script);

    run_rendered_script(tmpdir.path(), &script_path, 0);

    let log =
        fs::read_to_string(tmpdir.path().join(".hpc-compose/12345/logs/worker.log")).expect("log");
    assert!(log.contains("node_meta=node01|1|node01|/hpc-compose/job/allocation/nodes.txt"));
}

#[test]
fn render_uses_distinct_internal_ids_for_punctuation_variants() {
    let mk_service = |name: &str| RuntimeService {
        read_only: false,
        name: name.into(),
        runtime_image: PathBuf::from(format!("/shared/cache/{name}.sqsh")),
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: Some(ReadinessSpec::Log {
            pattern: "ready".into(),
            timeout: Some(crate::spec::SpecDuration(5)),
        }),
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![mk_service("api.v1"), mk_service("api_v1")],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("launch_api_x2e_v1()"));
    assert!(script.contains("launch_api_x5f_v1()"));
    assert!(script.contains("$LOG_DIR/api_x2e_v1.log"));
    assert!(script.contains("$LOG_DIR/api_x5f_v1.log"));
    assert!(script.contains("'--job-name=hpc-compose:api_x2e_v1'"));
    assert!(script.contains("'--job-name=hpc-compose:api_x5f_v1'"));
}

#[test]
fn top_level_gpu_branch_and_unreachable_working_dir_guard_are_covered() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            gpus: Some(4),
            ..SlurmConfig::default()
        },
        ordered_services: vec![RuntimeService {
            read_only: false,
            name: "svc".into(),
            runtime_image: PathBuf::from("/shared/cache/svc.sqsh"),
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
            prepare: None,
            source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
        }],
    };
    let script = render_script(&plan).expect("script");
    assert!(script.contains("#SBATCH --gpus=4"));

    assert!(
        execution_argv(&ExecutionSpec::ImageDefault, Some("/work")).is_empty(),
        "unvalidated ImageDefault + working_dir must degrade cleanly instead of panicking"
    );
    let err = super::command::try_execution_argv(&ExecutionSpec::ImageDefault, Some("/work"))
        .expect_err("try_execution_argv should reject ImageDefault with working_dir");
    assert!(err.to_string().contains("working_dir"), "{err}");
}

#[test]
fn render_waits_only_on_declared_dependencies() {
    let provider = RuntimeService {
        read_only: false,
        name: "a".into(),
        runtime_image: PathBuf::from("/shared/cache/a.sqsh"),
        execution: ExecutionSpec::Shell("echo a".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: Some(ReadinessSpec::Log {
            pattern: "ready".into(),
            timeout: Some(crate::spec::SpecDuration(30)),
        }),
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    let unrelated = RuntimeService {
        read_only: false,
        name: "b".into(),
        runtime_image: PathBuf::from("/shared/cache/b.sqsh"),
        execution: ExecutionSpec::Shell("echo b".into()),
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
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    let dependent = RuntimeService {
        read_only: false,
        name: "c".into(),
        runtime_image: PathBuf::from("/shared/cache/c.sqsh"),
        execution: ExecutionSpec::Shell("echo c".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: vec![ServiceDependency {
            name: "a".into(),
            condition: DependencyCondition::ServiceHealthy,
            implicit: false,
        }],
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![provider, unrelated, dependent],
    };

    let script = render_script(&plan).expect("script");
    let launch_a = script.find("launch_a\n").expect("launch a");
    let launch_b = script.find("launch_b\n").expect("launch b");
    let wait_a = script
        .find("wait_for_service_healthy 'a' 'c' wait_until_a_ready")
        .expect("healthy wait");
    let launch_c = script.find("launch_c\n").expect("launch c");
    assert!(launch_a < launch_b);
    assert!(launch_b < wait_a);
    assert!(wait_a < launch_c);
    let started_check = script
        .find("wait_for_service_started \"$dependency\" \"$target\" || return $?")
        .expect("started check");
    let healthy_cache = script
        .find("if [[ \"${SERVICE_HEALTHY[index]:-0}\" == \"1\" ]]")
        .expect("healthy cache");
    assert!(started_check < healthy_cache);
    assert!(script.contains("\"healthy\":"));
}

#[test]
fn render_supports_completed_dependency_and_binding_flags() {
    let preprocess = RuntimeService {
        read_only: false,
        name: "preprocess".into(),
        runtime_image: PathBuf::from("/shared/cache/preprocess.sqsh"),
        execution: ExecutionSpec::Shell("echo preprocess".into()),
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
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://alpine:3.20".into()),
    };
    let trainer = RuntimeService {
        read_only: false,
        name: "trainer".into(),
        wrap: None,
        runtime_image: PathBuf::from("/shared/cache/trainer.sqsh"),
        execution: ExecutionSpec::Shell("echo trainer".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        depends_on: vec![ServiceDependency {
            name: "preprocess".into(),
            condition: DependencyCondition::ServiceCompletedSuccessfully,
            implicit: false,
        }],
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig {
            gpus_per_task: Some(1),
            cpus_per_gpu: Some(8),
            gpu_bind: Some("closest".into()),
            cpu_bind: Some("cores".into()),
            mpi: Some(MpiConfig {
                mpi_type: MpiType::new("pmix_v4").expect("mpi type"),
                profile: None,
                implementation: None,
                expected_ranks: None,
                host_mpi: None,
            }),
            ..ServiceSlurmConfig::default()
        },
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://ubuntu:24.04".into()),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            gpus_per_node: Some(4),
            mem_per_gpu: Some("40G".into()),
            distribution: Some("block:block".into()),
            hint: Some("nomultithread".into()),
            ..SlurmConfig::default()
        },
        ordered_services: vec![preprocess, trainer],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("#SBATCH --gpus-per-node=4"));
    assert!(script.contains("#SBATCH --mem-per-gpu=40G"));
    assert!(script.contains("#SBATCH --distribution=block:block"));
    assert!(script.contains("#SBATCH --hint=nomultithread"));
    assert!(script.contains("wait_for_service_completed_successfully 'preprocess' 'trainer'"));
    assert!(script.contains("\"completed_successfully\":"));
    let srun = display_srun_command(&plan.ordered_services[1]).join(" ");
    assert!(srun.contains("--gpus-per-task=1"));
    assert!(srun.contains("--cpus-per-gpu=8"));
    assert!(srun.contains("--gpu-bind=closest"));
    assert!(srun.contains("--cpu-bind=cores"));
    assert!(srun.contains("--mpi=pmix_v4"));
}

#[test]
fn render_includes_failure_policy_arrays_and_restart_handlers() {
    let restart_service = RuntimeService {
        read_only: false,
        name: "api".into(),
        runtime_image: PathBuf::from("/shared/cache/api.sqsh"),
        execution: ExecutionSpec::Shell("echo api".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: crate::spec::ServiceFailurePolicy {
            mode: ServiceFailureMode::RestartOnFailure,
            max_restarts: 3,
            backoff_seconds: 5,
            window_seconds: 60,
            max_restarts_in_window: 3,
        },
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    let ignore_service = RuntimeService {
        read_only: false,
        name: "worker".into(),
        runtime_image: PathBuf::from("/shared/cache/worker.sqsh"),
        execution: ExecutionSpec::Shell("echo worker".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: crate::spec::ServiceFailurePolicy {
            mode: ServiceFailureMode::Ignore,
            max_restarts: 0,
            backoff_seconds: 0,
            window_seconds: 0,
            max_restarts_in_window: 0,
        },
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://python:3.11-slim".into()),
    };
    let dependent = RuntimeService {
        read_only: false,
        name: "client".into(),
        runtime_image: PathBuf::from("/shared/cache/client.sqsh"),
        execution: ExecutionSpec::Shell("echo client".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: vec![ServiceDependency {
            name: "api".into(),
            condition: DependencyCondition::ServiceStarted,
            implicit: false,
        }],
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://alpine:3".into()),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![restart_service, ignore_service, dependent],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("SERVICE_FAILURE_POLICY_MODE=()"));
    assert!(script.contains("SERVICE_MAX_RESTARTS=()"));
    assert!(script.contains("SERVICE_BACKOFF_SECONDS=()"));
    assert!(script.contains("SERVICE_WINDOW_SECONDS=()"));
    assert!(script.contains("SERVICE_MAX_RESTARTS_IN_WINDOW=()"));
    assert!(script.contains("SERVICE_RESTART_COUNT=()"));
    assert!(script.contains("SERVICE_RESTART_FAILURES_IN_WINDOW=()"));
    assert!(script.contains("SERVICE_RESTART_FAILURE_TIMESTAMPS=()"));
    assert!(script.contains("SERVICE_LAST_EXIT_CODE=()"));
    assert!(script.contains("json_number_array()"));
    assert!(script.contains("\"failure_policy_mode\""));
    assert!(script.contains("\"restart_count\""));
    assert!(script.contains("\"max_restarts\""));
    assert!(script.contains("\"window_seconds\""));
    assert!(script.contains("\"max_restarts_in_window\""));
    assert!(script.contains("\"restart_failures_in_window\""));
    assert!(script.contains("\"restart_failure_timestamps\""));
    assert!(script.contains("\"last_exit_code\""));
    assert!(script.contains("prune_restart_window()"));
    assert!(script.contains("handle_service_exit()"));
    assert!(script.contains("mode=${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}"));
    assert!(script.contains("if [[ \"$mode\" == \"ignore\" ]]"));
    assert!(script.contains("if [[ \"$mode\" == \"restart_on_failure\" ]]"));
    assert!(script.contains("local window_seconds=${SERVICE_WINDOW_SECONDS[index]:-0}"));
    assert!(
        script.contains("local max_restarts_in_window=${SERVICE_MAX_RESTARTS_IN_WINDOW[index]:-0}")
    );
    assert!(script.contains(
        "local restart_failures_in_window=${SERVICE_RESTART_FAILURES_IN_WINDOW[index]:-0}"
    ));
    assert!(script.contains("SERVICE_RESTART_COUNT[index]=\"$next_restart\""));
    assert!(script.contains("local launch_fn=${SERVICE_LAUNCH_FNS[index]:-}"));
    assert!(script.contains("local index=${SERVICE_INDEX_BY_NAME[\"$name\"]:-}"));
    assert!(script.contains("emit_dependency_failure_diagnostic()"));
    assert!(script.contains("Service '$failed_service' is required by:"));
    assert!(script.contains("'restart_on_failure' 3 5 60 3"));
    assert!(script.contains("'ignore' 0 0 0 0"));
}

#[test]
fn render_metrics_sampler_when_enabled() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            metrics: Some(crate::spec::MetricsConfig {
                enabled: Some(true),
                interval: Some(crate::spec::SpecDuration(3)),
                collectors: vec![
                    MetricsCollector::Gpu,
                    MetricsCollector::Slurm,
                    MetricsCollector::Cpu,
                ],
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");
    assert_bash_syntax(&script);
    assert!(script.contains("METRICS_DIR=\"$JOB_TMP/metrics\""));
    assert!(script.contains("start_metrics_sampler"));
    assert!(script.contains("metrics_sampler_loop"));
    assert!(script.contains("nvidia-smi --query-gpu="));
    assert!(script.contains("sstat --allsteps --jobs \"$SLURM_JOB_ID\""));
    // AllocTRES is a sacct (allocation) field that sstat rejects; the collector
    // must request usage fields only and parse the resulting 6 columns.
    assert!(!script.contains("AllocTRES"));
    assert!(script.contains("--format=JobID,NTasks,AveCPU,AveRSS,MaxRSS,TRESUsageInAve"));
    assert!(script.contains("(( ${#fields[@]} != 6 ))"));
    assert!(script.contains("stop_metrics_sampler"));
    // E1: stop must flush one final synchronous sample, bounded so a hung
    // nvidia-smi/sstat cannot delay job teardown, before killing the loop.
    assert!(script.contains("final_metrics_sample"));
    assert!(script.contains("  final_metrics_sample\n"));
    assert!(script.contains("local budget_seconds=10"));
    assert!(script.contains("sample_metrics_once &"));
    assert!(script.contains("GPU_COLLECTOR_ENABLED=1"));
    assert!(script.contains("SLURM_COLLECTOR_ENABLED=1"));
    assert!(script.contains("sample_gpu_metrics_all_nodes"));
    assert!(script.contains("--ntasks-per-node=1 --exact --overlap bash -s --"));
    assert!(!script.contains("gpu-sample-node.sh"));
    assert!(!script.contains("cpu-sample-node.sh"));
    assert!(!script.contains("diagnostics-node.sh"));
    assert!(!script.contains("source \"$state_file\""));
    assert!(script.contains("METRICS_SUPERVISOR_DIR=\"\""));
    assert!(script.contains("\"coverage_bytes\":"));
    // E6: multi-node GPU fanout must degrade to batch-node sampling on srun
    // failure rather than marking the whole collector unavailable.
    assert!(
        script.contains("multi-node GPU fanout failed through srun; sampling the batch node only")
    );
    assert!(script.contains("multi-node GPU fanout degraded to batch-node sampling"));
    assert!(script.contains("local fallback_status=$?"));
    assert!(script.contains("record_gpu_coverage_tick batch_node 1 1"));
    assert!(script.contains("record_gpu_coverage_tick allocation \"$tick_observed\""));
    assert!(script.contains("METRICS_DIAGNOSTICS_DIR=\"$METRICS_DIR/diagnostics\""));
    assert!(script.contains("nvidia-smi topo -m"));
    // Sampled CPU collector: enabled flag, /proc/stat source, cpu.jsonl output,
    // wired into sample_metrics_once, plus its own multi-node fanout + fallback.
    assert!(script.contains("CPU_COLLECTOR_ENABLED=1"));
    assert!(script.contains("CPU_METRICS_FILE=\"$METRICS_DIR/cpu.jsonl\""));
    assert!(script.contains("emit_cpu_sample_row"));
    assert!(script.contains("${HPC_COMPOSE_PROC_STAT_PATH:-/proc/stat}"));
    assert!(script.contains("  sample_gpu_metrics \"$cycle_sampled_at\" \"$cycle_ts\"\n"));
    assert!(script.contains("  sample_slurm_metrics \"$cycle_sampled_at\"\n"));
    assert!(script.contains("  sample_cpu_metrics \"$cycle_sampled_at\" \"$cycle_ts\"\n"));
    assert!(script.contains("sample_cpu_metrics_all_nodes"));
    assert!(script.contains("record_cpu_coverage_tick batch_node 1 1"));
    assert!(script.contains("record_cpu_coverage_tick allocation \"$tick_observed\""));
    assert!(script.contains("<<'HPC_COMPOSE_CPU_SAMPLE_NODE'"));
    assert!(
        script.contains("multi-node CPU fanout failed through srun; sampling the batch node only")
    );
    assert!(script.contains("multi-node CPU fanout degraded to batch-node sampling"));
    assert!(script.contains(": > \"$CPU_METRICS_FILE\""));
    // Per-service GPU attribution: process rows must carry the raw cgroup and
    // SLURM_PROCID/SLURM_LOCALID captures (parsed later by `stats`), and the
    // sampler must record the live step-id -> step-name map in steps.jsonl.
    assert!(script.contains("STEP_MAP_FILE=\"$METRICS_DIR/steps.jsonl\""));
    assert!(script.contains(": > \"$STEP_MAP_FILE\""));
    assert!(script.contains("capture_step_map"));
    assert!(script.contains("squeue --noheader --steps --jobs \"$SLURM_JOB_ID\""));
    assert!(script.contains("gpu_process_cgroup"));
    assert!(script.contains("gpu_process_environ_value"));
    assert!(script.contains("\"cgroup\":%s,\"slurm_procid\":%s,\"slurm_localid\":%s"));
    // The attribution probes appear in both the in-process sampler and the
    // self-contained multi-node fanout script.
    assert!(script.matches("gpu_process_cgroup() {").count() >= 2);
    // Attribution capture failures use the warn-once diagnostics channel and
    // must never fail the sampler tick or the job.
    assert!(script.contains("STEPS_WARNING_EMITTED"));
    assert!(script.contains("per-service GPU attribution will stay null"));
}

#[test]
fn render_structured_software_env_before_setup_and_service_launch() {
    let mut service = runtime_service();
    service.slurm.software_env = crate::spec::SoftwareEnvConfig {
        modules: crate::spec::ModuleEnvSpec {
            purge: false,
            load: vec!["netcdf/4.9".into()],
        },
        spack: None,
        env: BTreeMap::from([("OMP_NUM_THREADS".into(), "8".into())]),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            setup: vec!["echo setup".into()],
            software_env: crate::spec::SoftwareEnvConfig {
                modules: crate::spec::ModuleEnvSpec {
                    purge: true,
                    load: vec!["cuda/12.4".into()],
                },
                spack: Some(crate::spec::SpackEnvSpec {
                    view: "/shared/spack/views/ml".into(),
                }),
                env: BTreeMap::from([
                    ("HDF5_USE_FILE_LOCKING".into(), "FALSE".into()),
                    ("OMP_NUM_THREADS".into(), "2".into()),
                ]),
            },
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    let top_level = script
        .find("hpc_compose_module purge")
        .expect("top-level x-env");
    let setup = script.find("echo setup").expect("setup");
    assert!(top_level < setup);
    assert!(script.contains("hpc_compose_module load 'cuda/12.4'"));
    assert!(script.contains("hpc_compose_module load 'netcdf/4.9'"));
    assert!(script.contains("if [[ -d '/shared/spack/views/ml'/bin ]]; then export PATH='/shared/spack/views/ml'/bin:\"$PATH\"; fi"));
    assert!(
        script
            .contains("local -a software_env=('HDF5_USE_FILE_LOCKING=FALSE' 'OMP_NUM_THREADS=8')")
    );
    assert!(script.contains("HDF5_USE_FILE_LOCKING"));
    assert!(script.contains("OMP_NUM_THREADS"));
}

#[test]
fn render_artifact_collection_helpers_when_enabled() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            artifacts: Some(crate::spec::ArtifactsConfig {
                collect: ArtifactCollectPolicy::OnFailure,
                export_dir: Some("./results/${SLURM_JOB_ID}".into()),
                paths: vec![
                    "/hpc-compose/job/metrics/**".into(),
                    "/hpc-compose/job/checkpoints/*.pt".into(),
                ],
                bundles: BTreeMap::new(),
                ..Default::default()
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("ARTIFACTS_DIR=\"$JOB_TMP/artifacts\""));
    assert!(script.contains("ARTIFACTS_MANIFEST_FILE=\"$ARTIFACTS_DIR/manifest.json\""));
    assert!(script.contains("ARTIFACTS_COLLECT_POLICY='on_failure'"));
    assert!(script.contains("ARTIFACT_BUNDLE_NAMES=('default')"));
    assert!(script.contains("ARTIFACT_PATTERN_BUNDLES=('default' 'default')"));
    assert!(script.contains("ARTIFACT_SOURCE_PATTERNS=('/hpc-compose/job/metrics/**' '/hpc-compose/job/checkpoints/*.pt')"));
    assert!(script.contains("collect_artifacts \"$code\" || true"));
    assert!(script.contains("host_pattern=\"$JOB_TMP${declared_pattern#/hpc-compose/job}\""));
    assert!(script.contains("container_match=\"/hpc-compose/job${matched#\"$JOB_TMP\"}\""));
    assert!(script.contains("write_artifact_bundles_json"));
}

#[test]
fn render_service_assertions_in_cleanup_before_artifacts() {
    let mut service = runtime_service();
    service.assertions = Some(ServiceAssertSpec {
        exit_code: Some(0),
        artifacts_contain: Some("model/*.pt".into()),
        max_duration: Some(crate::spec::SpecDuration(7200)),
    });
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            artifacts: Some(crate::spec::ArtifactsConfig {
                collect: ArtifactCollectPolicy::Always,
                export_dir: Some("./results/${SLURM_JOB_ID}".into()),
                paths: vec!["/hpc-compose/job/model/*.pt".into()],
                bundles: BTreeMap::new(),
                ..Default::default()
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("script");
    assert!(script.contains("SERVICE_ASSERT_EXIT_CODES=()"));
    assert!(script.contains("evaluate_assertions || assertion_status=$?"));
    assert!(
        script.contains(
            "SERVICE_ASSERT_ARTIFACT_PATTERNS[assert_index]='/hpc-compose/job/model/*.pt'"
        )
    );
    assert!(script.contains("SERVICE_ASSERT_MAX_DURATIONS[assert_index]='7200'"));
    let assertions_pos = script
        .find("evaluate_assertions || assertion_status=$?")
        .expect("assertions");
    let artifacts_pos = script
        .find("collect_artifacts \"$code\" || true")
        .expect("artifacts");
    assert!(assertions_pos < artifacts_pos);
}

#[test]
fn render_resume_helpers_when_enabled() {
    let mut plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };
    plan.slurm.resume = Some(ResumeConfig {
        path: "/shared/runs/demo".into(),
    });

    let script = render_script(&plan).expect("script");
    assert!(script.contains("RESUME_ENABLED=1"));
    assert!(script.contains("JOB_TMP=\"$JOB_ROOT/attempts/$ATTEMPT\""));
    assert!(script.contains("append_unique_mount \"$RESUME_HOST_PATH:$RESUME_CONTAINER_PATH\""));
    assert!(script.contains("launch_env+=(\"HPC_COMPOSE_RESUME_DIR=$RESUME_CONTAINER_PATH\")"));
    assert!(script.contains("launch_env+=(\"HPC_COMPOSE_ATTEMPT=$ATTEMPT\")"));
    assert!(script.contains("launch_env+=(\"HPC_COMPOSE_IS_RESUME=$IS_RESUME\")"));
    assert!(script.contains("update_latest_runtime_links"));
    assert!(script.contains("write_resume_metadata"));
}

#[test]
fn render_resume_dir_is_backend_aware() {
    // Host backend: HPC_COMPOSE_RESUME_DIR must be the real on-node
    // $RESUME_HOST_PATH, not the container mount point /hpc-compose/resume which
    // is never mounted under `host` (regression test — a resuming host service
    // would otherwise read an unmounted path).
    let mut host_service = runtime_service();
    host_service.source = crate::planner::ImageSource::Host;
    host_service.runtime_image = PathBuf::new();
    let host_plan = RuntimePlan {
        name: "resume-host".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            resume: Some(ResumeConfig {
                path: "/shared/runs/demo".into(),
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![host_service],
    };
    let host_script = render_script(&host_plan).expect("host script");
    assert!(host_script.contains("launch_env+=(\"HPC_COMPOSE_RESUME_DIR=$RESUME_HOST_PATH\")"));
    assert!(
        !host_script.contains("launch_env+=(\"HPC_COMPOSE_RESUME_DIR=$RESUME_CONTAINER_PATH\")")
    );

    // Container backends bind-mount $RESUME_HOST_PATH at $RESUME_CONTAINER_PATH.
    let container_plan = RuntimePlan {
        name: "resume-container".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Pyxis,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            resume: Some(ResumeConfig {
                path: "/shared/runs/demo".into(),
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };
    let container_script = render_script(&container_plan).expect("container script");
    assert!(
        container_script
            .contains("launch_env+=(\"HPC_COMPOSE_RESUME_DIR=$RESUME_CONTAINER_PATH\")")
    );
    assert!(
        !container_script.contains("launch_env+=(\"HPC_COMPOSE_RESUME_DIR=$RESUME_HOST_PATH\")")
    );
}

#[test]
fn rendered_resume_script_preserves_prior_attempts_and_updates_latest_links() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_fake_runtime_srun(tmpdir.path());
    let resume_dir = tmpdir.path().join("resume");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            artifacts: Some(crate::spec::ArtifactsConfig {
                collect: ArtifactCollectPolicy::Always,
                export_dir: Some("./results/${SLURM_JOB_ID}".into()),
                paths: vec!["/hpc-compose/job/checkpoints/**".into()],
                bundles: BTreeMap::new(),
                ..Default::default()
            }),
            resume: Some(ResumeConfig {
                path: resume_dir.display().to_string(),
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![RuntimeService {
            execution: ExecutionSpec::Shell("echo resume".into()),
            environment: Vec::new(),
            working_dir: None,
            readiness: None,
            ..runtime_service()
        }],
    };
    let script = render_script(&plan).expect("script");
    let script_path = tmpdir.path().join("resume.sbatch");
    write_executable(&script_path, &script);

    run_rendered_script(tmpdir.path(), &script_path, 0);
    run_rendered_script(tmpdir.path(), &script_path, 1);

    let job_root = tmpdir.path().join(".hpc-compose/12345");
    let attempt0_log = job_root.join("attempts/0/logs/worker.log");
    let attempt1_log = job_root.join("attempts/1/logs/worker.log");
    assert!(attempt0_log.exists());
    assert!(attempt1_log.exists());
    assert!(
        fs::read_to_string(&attempt0_log)
            .expect("attempt0 log")
            .contains("resume_dir=/hpc-compose/resume attempt=0 is_resume=0")
    );
    assert!(
        fs::read_to_string(&attempt1_log)
            .expect("attempt1 log")
            .contains("resume_dir=/hpc-compose/resume attempt=1 is_resume=1")
    );

    assert_eq!(
        fs::read_link(job_root.join("logs")).expect("logs symlink"),
        PathBuf::from("attempts/1/logs")
    );
    assert_eq!(
        fs::read_link(job_root.join("artifacts")).expect("artifacts symlink"),
        PathBuf::from("attempts/1/artifacts")
    );
    assert_eq!(
        fs::read_link(job_root.join("state.json")).expect("state symlink"),
        PathBuf::from("attempts/1/state.json")
    );
    assert_eq!(
        fs::read_link(job_root.join("host.json")).expect("host symlink"),
        PathBuf::from("attempts/1/host.json")
    );

    assert!(
        job_root
            .join("attempts/0/artifacts/payload/checkpoints/checkpoint-0.txt")
            .exists()
    );
    assert!(
        job_root
            .join("attempts/1/artifacts/payload/checkpoints/checkpoint-1.txt")
            .exists()
    );

    let state: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(job_root.join("state.json")).expect("state"))
            .expect("state json");
    assert_eq!(state["attempt"], 1);
    assert_eq!(state["is_resume"], true);
    assert_eq!(state["resume_dir"], resume_dir.display().to_string());

    let manifest: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(job_root.join("artifacts/manifest.json")).expect("manifest"),
    )
    .expect("manifest json");
    assert_eq!(manifest["schema_version"], 4);
    assert_eq!(manifest["attempt"], 1);
    assert_eq!(manifest["is_resume"], true);
    assert_eq!(manifest["resume_dir"], resume_dir.display().to_string());
}

#[test]
fn rendered_resume_script_detects_existing_resume_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_fake_runtime_srun(tmpdir.path());
    let resume_dir = tmpdir.path().join("resume");
    fs::create_dir_all(resume_dir.join("_hpc-compose")).expect("resume meta dir");
    fs::write(
            resume_dir.join("_hpc-compose/latest.json"),
            r#"{"schema_version":1,"compose_name":"demo","job_id":"old","attempt":7,"updated_at":"2026-04-05T10:00:00Z"}"#,
        )
        .expect("seed metadata");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            resume: Some(ResumeConfig {
                path: resume_dir.display().to_string(),
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![RuntimeService {
            execution: ExecutionSpec::Shell("echo resume".into()),
            environment: Vec::new(),
            working_dir: None,
            readiness: None,
            ..runtime_service()
        }],
    };
    let script = render_script(&plan).expect("script");
    let script_path = tmpdir.path().join("resume-detect.sbatch");
    write_executable(&script_path, &script);

    run_rendered_script(tmpdir.path(), &script_path, 0);
    let log = fs::read_to_string(
        tmpdir
            .path()
            .join(".hpc-compose/12345/attempts/0/logs/worker.log"),
    )
    .expect("log");
    assert!(log.contains("is_resume=1"));
}

#[test]
fn rendered_script_restarts_failed_dependency_before_healthy_dependents_launch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_fake_runtime_srun_with_dependency_restart(tmpdir.path());
    let provider = RuntimeService {
        read_only: false,
        name: "api".into(),
        runtime_image: PathBuf::from("/shared/cache/api.sqsh"),
        execution: ExecutionSpec::Shell("echo api".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: Some(ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(1),
        }),
        assertions: None,
        failure_policy: ServiceFailurePolicy {
            mode: ServiceFailureMode::RestartOnFailure,
            max_restarts: 1,
            backoff_seconds: 1,
            window_seconds: 60,
            max_restarts_in_window: 1,
        },
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
    };
    let client = RuntimeService {
        read_only: false,
        name: "client".into(),
        runtime_image: PathBuf::from("/shared/cache/client.sqsh"),
        execution: ExecutionSpec::Shell("echo client".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: vec![ServiceDependency {
            name: "api".into(),
            condition: DependencyCondition::ServiceHealthy,
            implicit: false,
        }],
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: crate::planner::ImageSource::Remote("docker://alpine:3".into()),
    };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![provider, client],
    };
    let script = render_script(&plan).expect("script");
    let script_path = tmpdir.path().join("restart-dependency.sbatch");
    write_executable(&script_path, &script);

    run_rendered_script(tmpdir.path(), &script_path, 0);

    assert_eq!(
        fs::read_to_string(
            tmpdir
                .path()
                .join(".hpc-compose/fake-runtime-srun/hpc-compose_api.count"),
        )
        .expect("api count")
        .trim(),
        "2"
    );
    assert_eq!(
        fs::read_to_string(
            tmpdir
                .path()
                .join(".hpc-compose/fake-runtime-srun/hpc-compose_client.count"),
        )
        .expect("client count")
        .trim(),
        "1"
    );

    let state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/12345/state.json")).expect("state"),
    )
    .expect("state json");
    let api = state["services"]
        .as_array()
        .expect("services")
        .iter()
        .find(|service| service["service_name"] == "api")
        .expect("api");
    assert_eq!(api["restart_count"], 1);
    assert_eq!(api["window_seconds"], 60);
    assert_eq!(api["max_restarts_in_window"], 1);
    assert_eq!(api["restart_failures_in_window"], 1);
    assert_eq!(
        api["restart_failure_timestamps"]
            .as_array()
            .expect("timestamps")
            .len(),
        1
    );
    assert!(
        api["restart_failure_timestamps"]
            .as_array()
            .expect("timestamps")
            .iter()
            .all(|value| value.as_u64().is_some())
    );
}

#[test]
fn rendered_script_runs_host_hooks_on_each_restart_attempt() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_fake_runtime_srun_with_dependency_restart(tmpdir.path());
    let service = RuntimeService {
            read_only: false,
            name: "api".into(),
wrap: None,
            runtime_image: PathBuf::from("/shared/cache/api.sqsh"),
            execution: ExecutionSpec::Shell("echo api".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy {
                mode: ServiceFailureMode::RestartOnFailure,
                max_restarts: 1,
                backoff_seconds: 0,
                window_seconds: 60,
                max_restarts_in_window: 1,
            },
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig {
                prologue: Some(ServiceHookSpec {
                    context: ServiceHookContext::Host,
                    script: "printf 'prologue:%s\\n' \"$HPC_COMPOSE_SERVICE_NAME\" >> \"$SLURM_SUBMIT_DIR/hooks.log\"".into(),
                }),
                epilogue: Some(ServiceHookSpec {
                    context: ServiceHookContext::Host,
                    script: "printf 'epilogue:%s\\n' \"$HPC_COMPOSE_SERVICE_EXIT_CODE\" >> \"$SLURM_SUBMIT_DIR/hooks.log\"".into(),
                }),
                ..ServiceSlurmConfig::default()
            },
            prepare: None,
            source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
        };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let script = render_script(&plan).expect("script");
    let script_path = tmpdir.path().join("hooks-restart.sbatch");
    write_executable(&script_path, &script);

    run_rendered_script(tmpdir.path(), &script_path, 0);

    let hooks = fs::read_to_string(tmpdir.path().join("hooks.log")).expect("hooks log");
    assert_eq!(
        hooks.lines().collect::<Vec<_>>(),
        vec!["prologue:api", "epilogue:41", "prologue:api", "epilogue:0"]
    );
}

#[test]
fn rendered_script_runs_restart_event_hooks_best_effort() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_fake_runtime_srun_with_dependency_restart(tmpdir.path());
    let service = RuntimeService {
            read_only: false,
            name: "api".into(),
wrap: None,
            runtime_image: PathBuf::from("/shared/cache/api.sqsh"),
            execution: ExecutionSpec::Shell("echo api".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy {
                mode: ServiceFailureMode::RestartOnFailure,
                max_restarts: 1,
                backoff_seconds: 0,
                window_seconds: 60,
                max_restarts_in_window: 1,
            },
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig {
                hooks: vec![ServiceEventHookSpec {
                    on: ServiceHookEvent::Restart,
                    context: ServiceHookContext::Host,
                    script: "printf 'restart:%s:%s:%s:%s/%s:%s\\n' \"$HPC_COMPOSE_HOOK_PHASE\" \"$HPC_COMPOSE_SERVICE_NAME\" \"$HPC_COMPOSE_SERVICE_EXIT_CODE\" \"$HPC_COMPOSE_RESTART_COUNT\" \"$HPC_COMPOSE_MAX_RESTARTS\" \"$HPC_COMPOSE_ATTEMPT\" >> \"$SLURM_SUBMIT_DIR/events.log\"\nexit 9".into(),
                }],
                ..ServiceSlurmConfig::default()
            },
            prepare: None,
            source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
        };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let script = render_script(&plan).expect("script");
    let script_path = tmpdir.path().join("restart-event-hook.sbatch");
    write_executable(&script_path, &script);

    run_rendered_script(tmpdir.path(), &script_path, 0);

    let events = fs::read_to_string(tmpdir.path().join("events.log")).expect("events log");
    assert_eq!(
        events.lines().collect::<Vec<_>>(),
        vec!["restart:restart:api:41:1/1:0"]
    );
    let service_log = fs::read_to_string(tmpdir.path().join(".hpc-compose/12345/logs/api.log"))
        .expect("service log");
    assert!(service_log.contains("Event hook 'restart' for service 'api' exited with status 9"));
}

#[test]
fn rendered_script_runs_window_exhausted_hook_once() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    write_fake_runtime_srun_exit_sequence(tmpdir.path(), "loopy", &[41, 42]);
    let service = RuntimeService {
            read_only: false,
            name: "loopy".into(),
wrap: None,
            runtime_image: PathBuf::from("/shared/cache/loopy.sqsh"),
            execution: ExecutionSpec::Shell("echo loopy".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy {
                mode: ServiceFailureMode::RestartOnFailure,
                max_restarts: 5,
                backoff_seconds: 0,
                window_seconds: 60,
                max_restarts_in_window: 1,
            },
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig {
                hooks: vec![ServiceEventHookSpec {
                    on: ServiceHookEvent::WindowExhausted,
                    context: ServiceHookContext::Host,
                    script: "printf 'window:%s:%s:%s:%s/%s\\n' \"$HPC_COMPOSE_HOOK_PHASE\" \"$HPC_COMPOSE_SERVICE_NAME\" \"$HPC_COMPOSE_SERVICE_EXIT_CODE\" \"$HPC_COMPOSE_RESTART_FAILURES_IN_WINDOW\" \"$HPC_COMPOSE_MAX_RESTARTS_IN_WINDOW\" >> \"$SLURM_SUBMIT_DIR/events.log\"".into(),
                }],
                ..ServiceSlurmConfig::default()
            },
            prepare: None,
            source: crate::planner::ImageSource::Remote("docker://redis:7".into()),
        };
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let script = render_script(&plan).expect("script");
    let script_path = tmpdir.path().join("window-event-hook.sbatch");
    write_executable(&script_path, &script);

    let output = run_rendered_script_output(tmpdir.path(), &script_path, 0);
    assert!(
        !output.status.success(),
        "script unexpectedly succeeded\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let events = fs::read_to_string(tmpdir.path().join("events.log")).expect("events log");
    assert_eq!(
        events.lines().collect::<Vec<_>>(),
        vec!["window:window_exhausted:loopy:42:1/1"]
    );
}

#[test]
fn render_omits_metrics_sampler_when_disabled() {
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("script");
    assert!(!script.contains("METRICS_DIR=\"$JOB_TMP/metrics\""));
    assert!(!script.contains("start_metrics_sampler"));
    assert!(!script.contains("metrics_sampler_loop"));
}

fn run_metrics_bash(tmpdir: &std::path::Path, driver: &str) -> std::process::Output {
    let mut script = String::from("#!/usr/bin/env bash\nset -u\n");
    script.push_str(include_str!("shell/json.bash"));
    script.push('\n');
    render_metrics_helpers(&mut script);
    script.push_str(driver);
    let path = tmpdir.join("metrics.sh");
    fs::write(&path, &script).expect("write metrics script");
    Command::new(bash_executable())
        .arg(&path)
        .env("TMPDIR", tmpdir)
        .output()
        .expect("run metrics script")
}

#[test]
fn metrics_meta_is_written_as_valid_json_with_collector_states() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let meta = tmpdir.path().join("metrics-meta.json");
    let driver = format!(
        r#"
METRICS_META_FILE="{meta}"
METRICS_INTERVAL_SECONDS=5
SAMPLER_PID=4242
GPU_COLLECTOR_ENABLED=1
GPU_COLLECTOR_AVAILABLE=0
GPU_COLLECTOR_NOTE="nvidia-smi is not available on this node"
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COVERAGE_SCOPE=batch_node
GPU_COVERAGE_EXPECTED_NODES=4
GPU_COVERAGE_OBSERVED_NODES=1
GPU_COVERAGE_DEGRADED=1
GPU_COVERAGE_REASON="multi-node GPU fanout failed through srun"
SLURM_COLLECTOR_ENABLED=1
SLURM_COLLECTOR_AVAILABLE=1
SLURM_COLLECTOR_NOTE=""
SLURM_COLLECTOR_LAST_SAMPLED_AT="2024-01-01T00:00:00Z"
CPU_COLLECTOR_ENABLED=1
CPU_COLLECTOR_AVAILABLE=1
CPU_COLLECTOR_NOTE=""
CPU_COLLECTOR_LAST_SAMPLED_AT="2024-01-01T00:00:05Z"
CPU_COVERAGE_SCOPE=allocation
CPU_COVERAGE_EXPECTED_NODES=4
CPU_COVERAGE_OBSERVED_NODES=4
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_REASON=""
write_metrics_meta
"#,
        meta = meta.display()
    );
    let output = run_metrics_bash(tmpdir.path(), &driver);
    assert!(
        output.status.success(),
        "write_metrics_meta failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&meta).expect("read meta"))
            .expect("metrics meta must be valid JSON");
    assert_eq!(value["sampler_pid"], 4242);
    assert_eq!(value["interval_seconds"], 5);
    let collectors = value["collectors"].as_array().expect("collectors array");
    assert_eq!(collectors.len(), 3);
    assert_eq!(collectors[0]["name"], "gpu");
    assert_eq!(collectors[0]["enabled"], true);
    assert_eq!(collectors[0]["available"], false);
    assert_eq!(
        collectors[0]["note"],
        "nvidia-smi is not available on this node"
    );
    assert_eq!(collectors[0]["last_sampled_at"], serde_json::Value::Null);
    assert_eq!(collectors[0]["coverage"]["scope"], "batch_node");
    assert_eq!(collectors[0]["coverage"]["expected_nodes"], 4);
    assert_eq!(collectors[0]["coverage"]["observed_nodes"], 1);
    assert_eq!(collectors[0]["coverage"]["degraded"], true);
    assert_eq!(collectors[1]["name"], "slurm");
    assert_eq!(collectors[1]["available"], true);
    assert_eq!(collectors[1]["note"], serde_json::Value::Null);
    assert_eq!(collectors[2]["name"], "cpu");
    assert_eq!(collectors[2]["enabled"], true);
    assert_eq!(collectors[2]["available"], true);
    assert_eq!(collectors[2]["note"], serde_json::Value::Null);
    assert_eq!(collectors[2]["last_sampled_at"], "2024-01-01T00:00:05Z");
    assert_eq!(collectors[2]["coverage"]["scope"], "allocation");
    assert_eq!(collectors[2]["coverage"]["observed_nodes"], 4);
}

#[test]
fn emit_cpu_sample_row_computes_delta_across_two_proc_stat_snapshots() {
    // Drive the generated cpu sampling function against two fixture /proc/stat
    // snapshots (path override), sharing one state file so the second call sees
    // the first call's counters and computes a non-idle/total delta.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let stat1 = tmpdir.path().join("stat1");
    let stat2 = tmpdir.path().join("stat2");
    let loadavg = tmpdir.path().join("loadavg");
    let state = tmpdir.path().join("cpu.state");
    let out = tmpdir.path().join("cpu.jsonl");
    // Aggregate cpu line: user nice system idle iowait irq softirq steal ...
    // Sample1: idle_all=800, non_idle=200, total=1000.
    fs::write(&stat1, "cpu  100 0 100 700 100 0 0 0 0 0\ncpu0 50 0 50 350 50 0 0 0 0 0\ncpu1 50 0 50 350 50 0 0 0 0 0\nintr 12345\n").expect("stat1");
    // Sample2: idle_all=1400, non_idle=400, total=1800. dt=800, di=600 -> 25.0%.
    fs::write(&stat2, "cpu  200 0 200 1300 100 0 0 0 0 0\ncpu0 100 0 100 650 50 0 0 0 0 0\ncpu1 100 0 100 650 50 0 0 0 0 0\nintr 99999\n").expect("stat2");
    fs::write(&loadavg, "0.50 0.40 0.30 1/234 5678\n").expect("loadavg");
    let driver = format!(
        r#"
emit_cpu_sample_row "2024-01-01T00:00:00Z" "nodeA" "{stat1}" "{loadavg}" "{state}" "{out}"
emit_cpu_sample_row "2024-01-01T00:00:05Z" "nodeA" "{stat2}" "{loadavg}" "{state}" "{out}"
"#,
        stat1 = stat1.display(),
        stat2 = stat2.display(),
        loadavg = loadavg.display(),
        state = state.display(),
        out = out.display(),
    );
    let output = run_metrics_bash(tmpdir.path(), &driver);
    assert!(
        output.status.success(),
        "emit_cpu_sample_row failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows: Vec<serde_json::Value> = fs::read_to_string(&out)
        .expect("read cpu.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).expect("cpu row must be valid JSON"))
        .collect();
    assert_eq!(rows.len(), 2, "one row per sample");
    // First sample has no prior counters: util is null, but cores/load present.
    assert_eq!(rows[0]["node"], "nodeA");
    assert_eq!(rows[0]["cpu_util_pct"], serde_json::Value::Null);
    assert_eq!(rows[0]["core_count"], 2);
    assert_eq!(rows[0]["loadavg_1m"], 0.5);
    // Second sample computes the delta.
    assert_eq!(rows[1]["cpu_util_pct"], 25.0);
    assert_eq!(rows[1]["core_count"], 2);
}

#[test]
fn emit_cpu_sample_row_marks_missing_proc_stat_unavailable() {
    // A missing /proc/stat must make the function return non-zero (so the
    // collector is marked unavailable) rather than erroring.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let out = tmpdir.path().join("cpu.jsonl");
    let driver = format!(
        r#"
if emit_cpu_sample_row "2024-01-01T00:00:00Z" "nodeA" "{missing}" "/nonexistent/loadavg" "{state}" "{out}"; then
  echo "unexpected-success"
else
  echo "unavailable rc=$?"
fi
"#,
        missing = tmpdir.path().join("does-not-exist").display(),
        state = tmpdir.path().join("cpu.state").display(),
        out = out.display(),
    );
    let output = run_metrics_bash(tmpdir.path(), &driver);
    assert!(output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("unavailable rc=1"),
        "missing /proc/stat should return non-zero: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(!out.exists(), "no cpu row should be written");
}

#[test]
fn final_metrics_sample_flushes_and_returns_promptly() {
    // E1: final_metrics_sample must run one synchronous sample and return once
    // it is flush-complete. With both collectors disabled the sample is a
    // near-instant no-op, so the bounded wait must not spin for its full budget.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let driver = r#"
GPU_COLLECTOR_ENABLED=0
SLURM_COLLECTOR_ENABLED=0
final_metrics_sample
echo "final-sample-returned rc=$?"
"#;
    let start = std::time::Instant::now();
    let output = run_metrics_bash(tmpdir.path(), driver);
    let elapsed = start.elapsed();
    assert!(
        output.status.success(),
        "final_metrics_sample failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("final-sample-returned rc=0"),
        "final_metrics_sample did not return cleanly: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        elapsed.as_secs() < 8,
        "final_metrics_sample should not spin its full budget on a no-op sample (took {elapsed:?})"
    );
}

fn run_artifact_bash(tmpdir: &std::path::Path, driver: &str) -> std::process::Output {
    // No `set -u`: the manifest writer expands several arrays that are legitimately
    // empty (e.g. bundles), which would trip unbound-variable checks.
    let mut script = String::from("#!/usr/bin/env bash\n");
    script.push_str(include_str!("shell/json.bash"));
    script.push('\n');
    render_artifact_helpers(&mut script);
    script.push_str(driver);
    let path = tmpdir.join("artifact.sh");
    fs::write(&path, &script).expect("write artifact script");
    Command::new(bash_executable())
        .arg(&path)
        .output()
        .expect("run artifact script")
}

#[test]
fn artifact_manifest_is_written_as_valid_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let manifest = tmpdir.path().join("manifest.json");
    let driver = format!(
        r#"
SLURM_JOB_ID=12345
ARTIFACTS_MANIFEST_FILE="{manifest}"
ARTIFACTS_COLLECT_POLICY=on_success
RESUME_ENABLED=0
ARTIFACT_SOURCE_PATTERNS=("out/*.txt" "logs/")
ARTIFACT_COPIED_RELATIVE_PATHS=("out/a.txt")
ARTIFACT_WARNINGS=("pattern logs/ matched nothing")
ARTIFACT_BUNDLE_NAMES=()
write_artifact_manifest success "out/a.txt"
"#,
        manifest = manifest.display()
    );
    let output = run_artifact_bash(tmpdir.path(), &driver);
    assert!(
        output.status.success(),
        "write_artifact_manifest failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&manifest).expect("read manifest"))
            .expect("artifact manifest must be valid JSON");
    assert_eq!(value["schema_version"], 4);
    assert_eq!(value["job_id"], "12345");
    assert_eq!(value["collect_policy"], "on_success");
    assert_eq!(value["job_outcome"], "success");
    // RESUME_ENABLED=0 -> resume fields are null.
    assert_eq!(value["attempt"], serde_json::Value::Null);
    assert_eq!(value["is_resume"], serde_json::Value::Null);
    assert_eq!(
        value["declared_source_patterns"],
        serde_json::json!(["out/*.txt", "logs/"])
    );
    assert_eq!(
        value["matched_source_paths"],
        serde_json::json!(["out/a.txt"])
    );
    assert_eq!(
        value["copied_relative_paths"],
        serde_json::json!(["out/a.txt"])
    );
    assert_eq!(
        value["warnings"],
        serde_json::json!(["pattern logs/ matched nothing"])
    );
    assert!(value["bundles"].is_object(), "bundles must be an object");
    assert_eq!(value["file_digests"], serde_json::json!({}));
}

#[test]
fn collect_artifacts_computes_digests_and_honors_timeout_budget() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let job_tmp = tmpdir.path().join("job");
    fs::create_dir_all(job_tmp.join("metrics")).expect("metrics");
    fs::write(job_tmp.join("metrics/a.txt"), b"alpha\n").expect("a");
    #[cfg(unix)]
    std::os::unix::fs::symlink("a.txt", job_tmp.join("metrics/latest")).expect("symlink");
    let artifacts_dir = tmpdir.path().join("artifacts");
    let payload_dir = artifacts_dir.join("payload");
    let manifest = artifacts_dir.join("manifest.json");

    let driver = format!(
        r#"
SLURM_JOB_ID=12345
JOB_TMP="{job_tmp}"
ARTIFACTS_DIR="{artifacts_dir}"
ARTIFACTS_PAYLOAD_DIR="{payload_dir}"
ARTIFACTS_MANIFEST_FILE="{manifest}"
ARTIFACTS_COLLECT_POLICY=always
ARTIFACTS_DIGESTS_ENABLED=1
ARTIFACTS_DIGEST_TIMEOUT_SECONDS=60
RESUME_ENABLED=0
ARTIFACT_BUNDLE_NAMES=('default')
ARTIFACT_PATTERN_BUNDLES=('default')
ARTIFACT_SOURCE_PATTERNS=('/hpc-compose/job/metrics/**')
collect_artifacts 0
"#,
        job_tmp = job_tmp.display(),
        artifacts_dir = artifacts_dir.display(),
        payload_dir = payload_dir.display(),
        manifest = manifest.display()
    );
    let output = run_artifact_bash(tmpdir.path(), &driver);
    assert!(
        output.status.success(),
        "collect_artifacts with digests failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let value: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&manifest).expect("read manifest"))
            .expect("valid manifest json");
    assert_eq!(value["schema_version"], 4);
    let digests = value["file_digests"]
        .as_object()
        .expect("file_digests object");
    // sha256("alpha\n") = 2d139e5f...
    let actual_hex = digests
        .get("metrics/a.txt")
        .and_then(|v| v.as_str())
        .expect("metrics/a.txt digest");
    assert_eq!(actual_hex.len(), 64);
    assert!(
        !digests.contains_key("metrics/latest"),
        "symlinks must not be hashed"
    );

    // Budget = 0 seconds immediately triggers null digest + warning without failing teardown.
    let driver_timeout = driver.replace(
        "ARTIFACTS_DIGEST_TIMEOUT_SECONDS=60",
        "ARTIFACTS_DIGEST_TIMEOUT_SECONDS=0",
    );
    let output_timeout = run_artifact_bash(tmpdir.path(), &driver_timeout);
    assert!(
        output_timeout.status.success(),
        "collect_artifacts budget expiry must not abort teardown: {}",
        String::from_utf8_lossy(&output_timeout.stderr)
    );
    let value_timeout: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&manifest).expect("read manifest"))
            .expect("valid manifest json");
    assert_eq!(
        value_timeout["file_digests"]["metrics/a.txt"],
        serde_json::Value::Null
    );
    assert!(
        value_timeout["warnings"]
            .as_array()
            .expect("warnings")
            .iter()
            .any(|w| w.as_str().is_some_and(|s| s.contains("digest budget")))
    );
}

#[test]
fn render_exports_parallelism_env_for_single_node_service() {
    // Default placement is single-node (nodes == 1), so the distributed helper
    // family is NOT emitted; TP/PP must still be exported.
    let mut service = runtime_service();
    service.slurm = ServiceSlurmConfig {
        parallelism: Some(ParallelismConfig {
            tensor: 2,
            pipeline: 4,
        }),
        ..ServiceSlurmConfig::default()
    };
    assert_eq!(service.placement.nodes, 1, "regression: single-node");
    let plan = RuntimePlan {
        name: "tp-pp".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let script = render_script(&plan).expect("script");
    assert!(
        script.contains("launch_env+=(\"HPC_COMPOSE_TP_SIZE=2\")"),
        "missing TP size export"
    );
    assert!(
        script.contains("launch_env+=(\"HPC_COMPOSE_PP_SIZE=4\")"),
        "missing PP size export"
    );
    // Single-node: must not have brought in the distributed master-addr export.
    assert!(
        !script.contains("HPC_COMPOSE_DIST_MASTER_ADDR"),
        "single-node service should not emit distributed helpers"
    );
}

#[test]
fn render_omits_parallelism_env_when_unset() {
    let service = runtime_service();
    let plan = RuntimePlan {
        name: "no-tp".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };
    let script = render_script(&plan).expect("script");
    assert!(!script.contains("HPC_COMPOSE_TP_SIZE"));
    assert!(!script.contains("HPC_COMPOSE_PP_SIZE"));
}

#[test]
fn parallelism_environment_names_surface_only_when_declared() {
    let mut service = runtime_service();
    assert!(parallelism_environment_names_for_service(&service).is_empty());
    service.slurm.parallelism = Some(ParallelismConfig {
        tensor: 1,
        pipeline: 1,
    });
    assert_eq!(
        parallelism_environment_names_for_service(&service),
        vec![
            "HPC_COMPOSE_TP_SIZE".to_string(),
            "HPC_COMPOSE_PP_SIZE".to_string()
        ]
    );
}

// Pins the global vs. per-service `x-slurm` precedence rule documented in
// docs/src/spec-reference.md ("Global vs. per-service `x-slurm` precedence"):
//   * The `#SBATCH` allocation header is rendered from the top-level `x-slurm`
//     block ONLY; per-service overrides never reach it.
//   * Each service's `srun` line is rendered from that service's per-service
//     `x-slurm` block; for the GPU/CPU/binding/distribution fields the global
//     value is NOT inherited onto the `srun` line.
//   * `ntasks` / `ntasks_per_node` DO inherit from the global block when the
//     service omits them (per-service overrides, then falls back to global).
fn plan_service_spec(image: &str, slurm: ServiceSlurmConfig) -> ServiceSpec {
    ServiceSpec {
        read_only: false,
        image: Some(image.to_string()),
        command: None,
        entrypoint: None,
        wrap: None,
        script: None,
        env_file: None,
        environment: EnvironmentSpec::None,
        volumes: Vec::new(),
        working_dir: None,
        depends_on: DependsOnSpec::None,
        readiness: None,
        assertions: None,
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        prepare: None,
        slurm,
    }
}

fn render_from_spec(global: SlurmConfig, services: BTreeMap<String, ServiceSpec>) -> String {
    let spec = ComposeSpec {
        version: None,
        secrets: BTreeMap::new(),
        name: Some("precedence-demo".into()),
        runtime: RuntimeConfig::default(),
        modules: crate::spec::ModuleEnvSpec::default(),
        spack: None,
        environment: EnvironmentSpec::None,
        slurm: global,
        services,
    };
    let plan = crate::planner::build_plan_with_options(
        std::path::Path::new("."),
        spec,
        crate::planner::PlanOptions::default(),
    )
    .expect("plan");
    let runtime = crate::runtime_plan::build_runtime_plan(&plan);
    render_script(&runtime).expect("script")
}

fn sbatch_header_lines(script: &str) -> Vec<&str> {
    script
        .lines()
        .filter(|line| line.starts_with("#SBATCH "))
        .collect()
}

fn srun_cmd_line(script: &str) -> &str {
    script
        .lines()
        .find(|line| line.contains("srun_cmd="))
        .expect("service srun_cmd line")
}

#[test]
fn global_and_per_service_x_slurm_precedence_is_pinned() {
    // --- Scope separation: header from global, srun line from per-service. ---
    // NOTE: `gpus` is deliberately NOT set alongside `gres` here — since the
    // gpus/gres cross-field guard landed, setting both in one scope is a hard
    // validation error (the old silent "gres wins" precedence no longer exists).
    let global = SlurmConfig {
        cpus_per_task: Some(8),
        gres: Some("gpu:global:4".into()),
        distribution: Some("cyclic".into()),
        ..SlurmConfig::default()
    };
    let worker = plan_service_spec(
        "alpine:latest",
        ServiceSlurmConfig {
            cpus_per_task: Some(2),
            gres: Some("gpu:svc:1".into()),
            distribution: Some("block:block".into()),
            ..ServiceSlurmConfig::default()
        },
    );
    let script = render_from_spec(global, BTreeMap::from([("worker".to_string(), worker)]));

    // The #SBATCH header carries the GLOBAL values, and only those.
    let header = sbatch_header_lines(&script).join("\n");
    assert!(
        header.contains("#SBATCH --cpus-per-task=8"),
        "header cpus: {header}"
    );
    assert!(
        header.contains("#SBATCH --gres=gpu:global:4"),
        "header gres: {header}"
    );
    assert!(
        header.contains("#SBATCH --distribution=cyclic"),
        "header dist: {header}"
    );
    // Per-service overrides never reach the allocation header.
    assert!(
        !header.contains("--cpus-per-task=2"),
        "header leaked svc cpus: {header}"
    );
    assert!(
        !header.contains("gpu:svc:1"),
        "header leaked svc gres: {header}"
    );
    assert!(
        !header.contains("--distribution=block:block"),
        "header leaked svc dist: {header}"
    );
    // A gres request alone emits no plain `--gpus` flag on the header.
    assert!(
        !header.contains("#SBATCH --gpus="),
        "header should carry gres only: {header}"
    );

    // The service srun line carries the PER-SERVICE values, and only those.
    let srun = srun_cmd_line(&script);
    assert!(srun.contains("--cpus-per-task=2"), "srun cpus: {srun}");
    assert!(srun.contains("--gres=gpu:svc:1"), "srun gres: {srun}");
    assert!(
        srun.contains("--distribution=block:block"),
        "srun dist: {srun}"
    );
    // Global values are NOT inherited onto the srun line for these fields.
    assert!(
        !srun.contains("--cpus-per-task=8"),
        "srun leaked global cpus: {srun}"
    );
    assert!(
        !srun.contains("gpu:global:4"),
        "srun leaked global gres: {srun}"
    );
    assert!(
        !srun.contains("--distribution=cyclic"),
        "srun leaked global dist: {srun}"
    );
    // A gres request alone emits no plain `--gpus` flag on the srun line either.
    assert!(
        !srun.contains("--gpus="),
        "srun should carry gres only: {srun}"
    );

    // --- ntasks_per_node: inherited from global when the service omits it. ---
    let global = SlurmConfig {
        nodes: Some(2),
        ntasks_per_node: Some(3),
        ..SlurmConfig::default()
    };
    let inheritor = plan_service_spec("alpine:latest", ServiceSlurmConfig::default());
    let script = render_from_spec(
        global.clone(),
        BTreeMap::from([("worker".to_string(), inheritor)]),
    );
    let header = sbatch_header_lines(&script).join("\n");
    assert!(
        header.contains("#SBATCH --ntasks-per-node=3"),
        "header tpn: {header}"
    );
    let srun = srun_cmd_line(&script);
    assert!(
        srun.contains("--ntasks-per-node=3"),
        "srun should inherit global ntasks-per-node: {srun}"
    );

    // --- ntasks_per_node: per-service value overrides the global one. ---
    let overrider = plan_service_spec(
        "alpine:latest",
        ServiceSlurmConfig {
            ntasks_per_node: Some(1),
            ..ServiceSlurmConfig::default()
        },
    );
    let script = render_from_spec(global, BTreeMap::from([("worker".to_string(), overrider)]));
    let header = sbatch_header_lines(&script).join("\n");
    // Header still reflects the global allocation request.
    assert!(
        header.contains("#SBATCH --ntasks-per-node=3"),
        "header tpn override: {header}"
    );
    let srun = srun_cmd_line(&script);
    assert!(
        srun.contains("--ntasks-per-node=1"),
        "srun should use per-service ntasks-per-node: {srun}"
    );
    assert!(
        !srun.contains("--ntasks-per-node=3"),
        "srun should not inherit global when overridden: {srun}"
    );
}

fn annotate_fixture_plan() -> RuntimePlan {
    let mut api = runtime_service();
    api.name = "api".into();
    api.readiness = Some(ReadinessSpec::Tcp {
        host: Some("127.0.0.1".into()),
        port: 8080,
        timeout: Some(crate::spec::SpecDuration(20)),
    });
    let mut worker = runtime_service();
    worker.name = "worker".into();
    worker.readiness = None;
    worker.depends_on = vec![ServiceDependency {
        name: "api".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];
    RuntimePlan {
        name: "annotated".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig {
            time: Some("00:10:00".into()),
            mem: Some("4G".into()),
            partition: Some("gpu".into()),
            requeue: Some(true),
            submit_args: vec!["--exclusive".into()],
            setup: vec!["module load cuda".into()],
            metrics: Some(crate::spec::MetricsConfig {
                enabled: Some(true),
                interval: Some(crate::spec::SpecDuration(5)),
                collectors: vec![MetricsCollector::Slurm],
            }),
            artifacts: Some(crate::spec::ArtifactsConfig {
                collect: ArtifactCollectPolicy::Always,
                export_dir: Some("./results/${SLURM_JOB_ID}".into()),
                paths: vec!["/hpc-compose/job/metrics/**".into()],
                bundles: BTreeMap::new(),
                ..Default::default()
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![api, worker],
    }
}

fn render_annotated_script(plan: &RuntimePlan) -> String {
    render_script_with_options(
        plan,
        &RenderOptions {
            annotate: true,
            ..RenderOptions::default()
        },
    )
    .expect("annotated script")
}

#[test]
fn annotate_places_field_comments_directly_above_their_directives() {
    let plan = annotate_fixture_plan();
    let script = render_annotated_script(&plan);
    // Field comments sit on their own line immediately above the directive
    // they explain (never trailing on the #SBATCH line itself).
    assert!(script.contains("# <- slurm.time\n#SBATCH --time=00:10:00\n"));
    assert!(script.contains("# <- slurm.mem\n#SBATCH --mem=4G\n"));
    assert!(script.contains("# <- slurm.partition\n#SBATCH --partition=gpu\n"));
    assert!(script.contains("# <- name\n#SBATCH --job-name=annotated\n"));
    assert!(script.contains("# <- slurm.requeue\n#SBATCH --requeue\n"));
    assert!(script.contains("# <- slurm.submit_args\n#SBATCH --exclusive\n"));
    // Readiness gates and dependency waits map back to their service fields.
    assert!(script.contains("# <- services.api.readiness.tcp\nwait_until_api_ready()"));
    assert!(
        script.contains(
            "# <- services.worker.depends_on[api].condition\nwait_for_service_healthy 'api' 'worker' wait_until_api_ready\n"
        )
    );
    // Feature-block banners name the section and the enabling field.
    assert!(script.contains("# --- artifact helpers (slurm.artifacts) ---\n"));
    assert!(script.contains("# --- metrics helpers (slurm.metrics) ---\n"));
    assert!(script.contains("# --- setup commands (slurm.setup) ---\nmodule load cuda\n"));
    assert!(script.contains("# --- service api (services.api) ---\n"));
    assert!(script.contains("# --- service worker (services.worker) ---\n"));
    // Annotated output must still be valid bash.
    assert_bash_syntax(&script);
}

#[test]
fn annotate_uses_job_name_source_when_set() {
    let mut plan = annotate_fixture_plan();
    plan.slurm.job_name = Some("annotated".into());
    let script = render_annotated_script(&plan);
    assert!(script.contains("# <- slurm.job_name\n#SBATCH --job-name=annotated\n"));
}

#[test]
fn annotate_off_renders_byte_identically_and_without_markers() {
    let plan = annotate_fixture_plan();
    let plain = render_script(&plan).expect("plain script");
    // The default render carries no annotation vocabulary at all.
    assert!(!plain.contains("# <- "));
    assert!(!plain.contains("# --- "));
    // Rendering through the span-collecting entry point with annotate off is
    // byte-identical to the plain render.
    let (unannotated, spans) =
        render_script_annotated(&plan, &RenderOptions::default()).expect("unannotated");
    assert_eq!(plain, unannotated);
    assert!(
        !spans.is_empty(),
        "spans are recorded even without comments"
    );
    // Stripping exactly the interleaved comment lines from an annotated render
    // reproduces the plain render byte-for-byte, so annotation cannot change
    // any generated line.
    let annotated = render_annotated_script(&plan);
    let stripped = annotated
        .lines()
        .filter(|line| !line.starts_with("# <- ") && !line.starts_with("# --- "))
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    assert_eq!(plain, stripped);
}

#[test]
fn annotate_banners_appear_only_when_their_feature_block_is_enabled() {
    let bare = RuntimePlan {
        name: "bare".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service()],
    };
    let script = render_annotated_script(&bare);
    assert!(!script.contains("artifact helpers (slurm.artifacts)"));
    assert!(!script.contains("metrics helpers (slurm.metrics)"));
    assert!(!script.contains("setup commands (slurm.setup)"));
    // Service banners always render: every service owns a launch function.
    assert!(script.contains("# --- service worker (services.worker) ---\n"));
}

#[test]
fn annotate_renders_cleanly_across_backends() {
    for backend in [RuntimeBackend::Host, RuntimeBackend::Pyxis] {
        let mut plan = annotate_fixture_plan();
        plan.runtime = crate::spec::RuntimeConfig {
            verify: None,
            isolation: None,
            backend,
            gpu: RuntimeGpuPolicy::default(),
        };
        let script = render_annotated_script(&plan);
        assert!(script.contains("# <- slurm.time\n#SBATCH --time=00:10:00\n"));
        assert_bash_syntax(&script);
    }
}

#[test]
fn spans_map_line_ranges_back_to_fields_without_comments() {
    let plan = annotate_fixture_plan();
    let (script, spans) =
        render_script_annotated(&plan, &RenderOptions::default()).expect("script with spans");
    let lines: Vec<&str> = script.lines().collect();

    let time = spans
        .iter()
        .find(|span| span.source == "slurm.time")
        .expect("time span");
    assert_eq!(time.start_line, time.end_line);
    assert_eq!(lines[time.start_line - 1], "#SBATCH --time=00:10:00");
    assert_eq!(time.section, None);

    let readiness = spans
        .iter()
        .find(|span| span.source == "services.api.readiness.tcp")
        .expect("readiness span");
    let readiness_lines = &lines[readiness.start_line - 1..readiness.end_line];
    assert_eq!(readiness_lines.first(), Some(&"wait_until_api_ready() {"));
    assert!(
        readiness_lines
            .iter()
            .any(|line| line.contains("wait_for_tcp"))
    );

    let dependency = spans
        .iter()
        .find(|span| span.source == "services.worker.depends_on[api].condition")
        .expect("dependency span");
    assert_eq!(
        lines[dependency.start_line - 1],
        "wait_for_service_healthy 'api' 'worker' wait_until_api_ready"
    );

    let metrics = spans
        .iter()
        .find(|span| span.source == "slurm.metrics")
        .expect("metrics span");
    assert_eq!(metrics.section.as_deref(), Some("metrics helpers"));
    assert!(metrics.end_line > metrics.start_line);
    let metrics_lines = &lines[metrics.start_line - 1..metrics.end_line];
    assert!(
        metrics_lines
            .iter()
            .any(|line| line.contains("start_metrics_sampler()"))
    );

    let service = spans
        .iter()
        .find(|span| span.source == "services.worker")
        .expect("service span");
    assert_eq!(service.section.as_deref(), Some("service worker"));
    let service_lines = &lines[service.start_line - 1..service.end_line];
    assert_eq!(service_lines.first(), Some(&"launch_worker() {"));
}

#[test]
fn spans_include_the_comment_line_when_comments_are_enabled() {
    let plan = annotate_fixture_plan();
    let (script, spans) = render_script_annotated(
        &plan,
        &RenderOptions {
            annotate: true,
            ..RenderOptions::default()
        },
    )
    .expect("annotated script with spans");
    let lines: Vec<&str> = script.lines().collect();
    let time = spans
        .iter()
        .find(|span| span.source == "slurm.time")
        .expect("time span");
    assert_eq!(time.end_line - time.start_line, 1);
    assert_eq!(lines[time.start_line - 1], "# <- slurm.time");
    assert_eq!(lines[time.end_line - 1], "#SBATCH --time=00:10:00");
}

#[test]
fn render_adds_launch_defaults_that_the_spec_can_override() {
    // OMP_NUM_THREADS follows cpus_per_task, Python output is unbuffered, and
    // TMPDIR follows the job scratch directory.
    let mut plan = signal_plan(SlurmConfig {
        cpus_per_task: Some(8),
        scratch: Some(ScratchConfig {
            scope: crate::spec::ScratchScope::NodeLocal,
            base: "/local/scratch".into(),
            mount: "/scratch".into(),
            cleanup: ScratchCleanupPolicy::Always,
        }),
        ..SlurmConfig::default()
    });
    let script = render_script(&plan).expect("script");
    assert!(script.contains("  launch_env+=(\"OMP_NUM_THREADS=8\")\n"));
    assert!(script.contains("  launch_env+=(\"PYTHONUNBUFFERED=1\")\n"));
    assert!(script.contains("    launch_env+=(\"TMPDIR=$SCRATCH_CONTAINER_PATH\")\n"));
    assert!(script.contains("OMP_NUM_THREADS,") || script.contains(",OMP_NUM_THREADS"));
    assert_bash_syntax(&script);

    // Values the spec sets win, and framework launchers keep their own thread default.
    plan.ordered_services[0].environment = vec![
        ("OMP_NUM_THREADS".into(), "2".into()),
        ("PYTHONUNBUFFERED".into(), String::new()),
        ("TMPDIR".into(), "/tmp/mine".into()),
    ];
    let script = render_script(&plan).expect("script");
    assert!(!script.contains("OMP_NUM_THREADS=8"));
    assert!(!script.contains("PYTHONUNBUFFERED=1"));
    assert!(!script.contains("TMPDIR=$SCRATCH"));
    // So does the cluster profile's environment for distributed services.
    plan.ordered_services[0].environment.clear();
    plan.slurm.nodes = Some(2);
    plan.ordered_services[0].placement = ServicePlacement {
        mode: ServicePlacementMode::Distributed,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(1),
        pin_to_primary_node: false,
        node_indices: None,
        exclude_indices: Vec::new(),
        allow_overlap: false,
    };
    let mut profile = ClusterProfile::default();
    profile
        .distributed
        .env
        .insert("TMPDIR".into(), "/local/tmp".into());
    let script = render_script_with_options(
        &plan,
        &RenderOptions {
            cluster_profile: Some(profile),
            ..RenderOptions::default()
        },
    )
    .expect("script");
    assert!(script.contains("TMPDIR=/local/tmp"));
    assert!(!script.contains("TMPDIR=$SCRATCH"));
    plan.slurm.nodes = None;
    plan.ordered_services[0].placement = ServicePlacement::default();
    plan.ordered_services[0].execution =
        ExecutionSpec::Shell("torchrun --nproc-per-node=4 train.py".into());
    assert!(
        !render_script(&plan)
            .expect("script")
            .contains("OMP_NUM_THREADS=8")
    );
}

#[test]
fn render_restores_step_export_after_restrictive_raw_export() {
    // sbatch hands --export=NONE to every srun through SLURM_EXPORT_ENV.
    for (arg, reset) in [
        ("--export=NONE", true),
        ("--export=PATH,HOME", true),
        ("--export=ALL,FOO=1", false),
    ] {
        let script = render_script(&signal_plan(SlurmConfig {
            submit_args: vec![arg.into()],
            ..SlurmConfig::default()
        }))
        .expect("script");
        assert_eq!(
            script.contains("\nexport SLURM_EXPORT_ENV=ALL\n"),
            reset,
            "{arg}"
        );
    }
}

#[test]
fn render_reports_allocation_context_and_service_times() {
    // The batch output names the allocation at the start and each service's
    // wall time at the end.
    let script = render_script(&signal_plan(SlurmConfig::default())).expect("script");
    assert!(script.contains("echo \"[hpc-compose] job ${SLURM_JOB_ID:-local}: "));
    assert!(script.contains("report_service_times() {\n"));
    assert!(script.contains("  report_service_times || true\n"));
    assert_bash_syntax(&script);
}

#[test]
fn rendered_script_targets_preserve_exact_sbatch_active_allocation_and_local_contracts() {
    let mut plan = signal_plan(crate::spec::SlurmConfig {
        time: Some("00:30:00".into()),
        mem: Some("16G".into()),
        burst_buffer: Some(crate::spec::BurstBufferConfig {
            directives: vec!["#BB create_persistent name=demo capacity=1GB".into()],
        }),
        setup: vec!["echo '#SBATCH literal inside setup'".into()],
        ..Default::default()
    });
    plan.ordered_services = vec![runtime_service()];

    let rendered = render_structured_script(&plan, &RenderOptions::default()).expect("structured");
    assert!(rendered.shebang().starts_with("#!/bin/bash\n"));
    assert!(
        rendered
            .header_comments()
            .contains("# shellcheck shell=bash\n")
    );
    assert!(
        rendered
            .sbatch_directives()
            .contains("#SBATCH --time=00:30:00\n")
    );
    assert!(
        rendered
            .body()
            .contains("#BB create_persistent name=demo capacity=1GB\n")
    );
    assert!(
        rendered
            .body()
            .contains("echo '#SBATCH literal inside setup'\n")
    );

    let sbatch = render_script_with_options(&plan, &RenderOptions::default()).expect("sbatch");
    assert_eq!(rendered.to_target_script(RenderTarget::Sbatch), sbatch);

    let (annotated_script, annotated_spans) =
        render_script_annotated(&plan, &RenderOptions::default()).expect("annotated");
    let (structured_script, structured_spans) = rendered.into_sbatch_and_spans();
    assert_eq!(structured_script, annotated_script);
    assert_eq!(structured_spans, annotated_spans);

    let active = render_script_for_target(
        &plan,
        &RenderOptions::default(),
        RenderTarget::ActiveAllocation,
    )
    .expect("active allocation");
    assert!(active.starts_with("#!/bin/bash\n# shellcheck shell=bash\n"));
    assert!(!active.lines().any(|line| line.starts_with("#SBATCH ")));
    assert!(active.contains("#BB create_persistent name=demo capacity=1GB\n"));
    assert!(active.contains("echo '#SBATCH literal inside setup'\n"));
    assert!(active.ends_with("monitor_services\n"));
    assert_bash_syntax(&active);

    let local = render_local_script_with_options(
        &plan,
        "local-1",
        "/opt/enroot/bin/enroot",
        &LocalRenderOptions::default(),
    )
    .expect("local");
    assert!(local.starts_with("#!/bin/bash\nset -euo pipefail\n"));
    assert!(!local.lines().any(|line| line.starts_with("#SBATCH ")));
    assert_eq!(local.matches("#!/bin/bash\n").count(), 2);
    assert!(local.contains("#BB create_persistent name=demo capacity=1GB\n"));
    assert!(local.contains("echo '#SBATCH literal inside setup'\n"));
    assert!(local.ends_with("monitor_services\n"));
    assert_bash_syntax(&local);
}

#[test]
fn internal_poll_sleep_validates_and_falls_back_to_one_second() {
    let mut script = String::from("#!/bin/bash\nset -euo pipefail\n");
    crate::render::runtime_env::render_poll_sleep_helper(&mut script);
    script.push_str(
        r#"
sleep() {
  printf '%s\n' "$*"
}
for val in "" "0.05" "1" "60" "0" "0.0" "-1" "--help" "abc" "61" "99999999999999999999"; do
  if [[ -z "$val" ]]; then
    unset HPC_COMPOSE_INTERNAL_POLL_SECONDS
  else
    export HPC_COMPOSE_INTERNAL_POLL_SECONDS="$val"
  fi
  internal_poll_sleep
done
"#,
    );
    let output = Command::new(bash_executable())
        .arg("-c")
        .arg(&script)
        .output()
        .expect("run internal_poll_sleep test");
    assert!(
        output.status.success(),
        "internal_poll_sleep failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "1\n0.05\n1\n60\n1\n1\n1\n1\n1\n1\n1\n"
    );
}

#[test]
fn wait_for_http_bounds_curl_timeout_and_detects_early_exit() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    let curl_log = tmpdir.path().join("curl.args");
    write_executable(
        &fake_bin.join("curl"),
        &format!(
            "#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"{}\"\nprintf '000'\n",
            curl_log.display()
        ),
    );

    let mut script = String::from("#!/bin/bash\nset -euo pipefail\n");
    script.push_str("WAIT_HELPER_EXITED=0\nWAIT_HELPER_EXIT_STATUS=\"\"\n");
    script.push_str(
        "reset_wait_helper_exit_state() { WAIT_HELPER_EXITED=0; WAIT_HELPER_EXIT_STATUS=\"\"; }\n",
    );
    script.push_str("record_wait_helper_exit() { WAIT_HELPER_EXITED=1; WAIT_HELPER_EXIT_STATUS=0; wait \"$1\" || WAIT_HELPER_EXIT_STATUS=$?; }\n");
    crate::render::runtime_env::render_poll_sleep_helper(&mut script);
    crate::render::readiness::render_readiness_helpers(&mut script);
    script.push_str(&format!(
        "export PATH=\"{}:$PATH\"\nexport HPC_COMPOSE_INTERNAL_POLL_SECONDS=0.05\nsleep 5 &\npid=$!\ntrap 'kill \"$pid\" 2>/dev/null || true' EXIT\nif wait_for_http \"$pid\" api http://127.0.0.1:19999/health 200 1; then exit 99; fi\n",
        fake_bin.display()
    ));

    let output = Command::new(bash_executable())
        .arg("-c")
        .arg(&script)
        .output()
        .expect("run wait_for_http test");
    assert!(
        output.status.success(),
        "wait_for_http test failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let logged = fs::read_to_string(&curl_log).expect("curl args");
    assert!(
        logged.contains("--connect-timeout 1 --max-time 1"),
        "expected curl to clamp timeout to remaining budget, got:\n{logged}"
    );
}

#[test]
fn complete_on_records_ready_at_stops_companions_without_first_failure_and_escalates_sigkill() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    write_executable(
        &bin_dir.join("srun"),
        r#"#!/bin/bash
set -euo pipefail
while [[ $# -gt 0 ]]; do
  case "$1" in
    sh|/bin/sh|bash|/bin/bash|env) break ;;
    *) shift ;;
  esac
done
exec "$@"
"#,
    );
    write_fake_scontrol(&bin_dir);

    let mut server = runtime_service();
    server.name = "server".into();
    server.source = crate::planner::ImageSource::Host;
    server.runtime_image = PathBuf::new();
    server.working_dir = None;
    server.execution = ExecutionSpec::Shell("echo ready-now; sleep 30".into());
    server.readiness = Some(ReadinessSpec::Log {
        pattern: "ready-now".into(),
        timeout: Some(crate::spec::SpecDuration(10)),
    });

    let mut client = runtime_service();
    client.name = "client".into();
    client.source = crate::planner::ImageSource::Host;
    client.runtime_image = PathBuf::new();
    client.working_dir = None;
    client.execution = ExecutionSpec::Shell("echo client-done".into());
    client.depends_on = vec![crate::spec::ServiceDependency {
        name: "server".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];
    client.readiness = None;

    let plan = RuntimePlan {
        name: "complete-on-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            complete_on: Some(vec!["client".into()]),
            teardown_grace: Some(crate::spec::SpecDuration(2)),
            ..SlurmConfig::default()
        },
        ordered_services: vec![server, client],
    };

    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    let script_path = tmpdir.path().join("complete-on.sbatch");
    write_executable(&script_path, &script);

    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "77001")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .output()
        .expect("run complete_on script");
    assert!(
        output.status.success(),
        "complete_on script failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/77001/state.json"))
            .expect("read state.json"),
    )
    .expect("parse state.json");
    assert_eq!(state["job_status"], "COMPLETED");
    assert_eq!(state["job_exit_code"], 0);
    let services = state["services"].as_array().expect("services array");
    let server_state = services
        .iter()
        .find(|s| s["service_name"] == "server")
        .expect("server state");
    let client_state = services
        .iter()
        .find(|s| s["service_name"] == "client")
        .expect("client state");
    assert!(
        server_state["ready_at"].as_u64().is_some(),
        "server should record ready_at: {server_state}"
    );
    assert!(
        server_state["ready_at"].as_u64() >= server_state["started_at"].as_u64(),
        "ready_at must be >= started_at: {server_state}"
    );
    assert_eq!(server_state["stop_reason"], "completed_trigger");
    assert_eq!(
        server_state["first_failure_exit_code"],
        serde_json::Value::Null,
        "companion stopped by complete_on must not record first_failure: {server_state}"
    );
    assert_eq!(client_state["completed_successfully"], true);
    assert_eq!(client_state["stop_reason"], serde_json::Value::Null);

    // Verify SIGTERM -> SIGKILL escalation when companion ignores SIGTERM.
    let mut stubborn = runtime_service();
    stubborn.name = "stubborn".into();
    stubborn.source = crate::planner::ImageSource::Host;
    stubborn.runtime_image = PathBuf::new();
    stubborn.working_dir = None;
    stubborn.execution = ExecutionSpec::Shell("trap '' TERM; echo stubborn-up; sleep 60".into());
    stubborn.readiness = Some(ReadinessSpec::Log {
        pattern: "stubborn-up".into(),
        timeout: Some(crate::spec::SpecDuration(10)),
    });
    let mut driver = runtime_service();
    driver.name = "driver".into();
    driver.source = crate::planner::ImageSource::Host;
    driver.runtime_image = PathBuf::new();
    driver.working_dir = None;
    driver.execution = ExecutionSpec::Shell("echo driver-done".into());
    driver.depends_on = vec![crate::spec::ServiceDependency {
        name: "stubborn".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];
    driver.readiness = None;
    let sigkill_plan = RuntimePlan {
        name: "sigkill-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            complete_on: Some(vec!["driver".into()]),
            teardown_grace: Some(crate::spec::SpecDuration(1)),
            ..SlurmConfig::default()
        },
        ordered_services: vec![stubborn, driver],
    };
    let sigkill_script = render_script(&sigkill_plan).expect("render sigkill script");
    let sigkill_path = tmpdir.path().join("sigkill.sbatch");
    write_executable(&sigkill_path, &sigkill_script);
    let start = std::time::Instant::now();
    let output = Command::new(bash_executable())
        .arg(&sigkill_path)
        .current_dir(tmpdir.path())
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "77002")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .output()
        .expect("run sigkill script");
    assert!(
        output.status.success(),
        "sigkill escalation script failed:\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        start.elapsed().as_secs() < 10,
        "expected SIGKILL escalation within ~1s grace, took {:?}",
        start.elapsed()
    );
    let sigkill_state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/77002/state.json"))
            .expect("read sigkill state.json"),
    )
    .expect("parse sigkill state.json");
    let stubborn_state = sigkill_state["services"]
        .as_array()
        .expect("services")
        .iter()
        .find(|s| s["service_name"] == "stubborn")
        .expect("stubborn state");
    assert_eq!(stubborn_state["stop_reason"], "completed_trigger");
    assert_eq!(
        stubborn_state["first_failure_exit_code"],
        serde_json::Value::Null
    );
}

/// On real Slurm the teardown signal reaches a service through
/// `scancel --signal` on its step. The fake-tool tests above never list a
/// step, so they only cover the direct-PID fallback.
#[test]
fn teardown_signals_listed_slurm_step_through_scancel_and_completes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    write_executable(
        &bin_dir.join("srun"),
        r#"#!/bin/bash
set -euo pipefail
while [[ $# -gt 0 ]]; do
  case "$1" in
    sh|/bin/sh|bash|/bin/bash|env) break ;;
    *) shift ;;
  esac
done
exec "$@"
"#,
    );
    write_fake_scontrol(&bin_dir);
    // The step list names the server's step, so the supervisor takes the
    // scancel path. This scancel records the request without delivering it,
    // which also forces the KILL escalation after the grace period.
    write_executable(
        &bin_dir.join("squeue"),
        "#!/bin/bash\nprintf '77003.0 hpc-compose:server\\n'\n",
    );
    let scancel_log = tmpdir.path().join("scancel.log");
    write_executable(
        &bin_dir.join("scancel"),
        &format!(
            "#!/bin/bash\nprintf '%s\\n' \"$*\" >>'{}'\n",
            scancel_log.display()
        ),
    );

    let mut server = runtime_service();
    server.name = "server".into();
    server.source = crate::planner::ImageSource::Host;
    server.runtime_image = PathBuf::new();
    server.working_dir = None;
    server.execution = ExecutionSpec::Shell("echo ready-now; exec sleep 30".into());
    server.readiness = Some(ReadinessSpec::Log {
        pattern: "ready-now".into(),
        timeout: Some(crate::spec::SpecDuration(10)),
    });

    let mut client = runtime_service();
    client.name = "client".into();
    client.source = crate::planner::ImageSource::Host;
    client.runtime_image = PathBuf::new();
    client.working_dir = None;
    client.execution = ExecutionSpec::Shell("echo client-done".into());
    client.depends_on = vec![crate::spec::ServiceDependency {
        name: "server".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];
    client.readiness = None;

    let plan = RuntimePlan {
        name: "scancel-teardown-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            complete_on: Some(vec!["client".into()]),
            teardown_grace: Some(crate::spec::SpecDuration(1)),
            ..SlurmConfig::default()
        },
        ordered_services: vec![server, client],
    };

    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    let script_path = tmpdir.path().join("scancel-teardown.sbatch");
    write_executable(&script_path, &script);

    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "77003")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        // Slurm batch shells run with TERM=dumb; a signal name evaluated as
        // an arithmetic variable would resolve to this value.
        .env("TERM", "dumb")
        .output()
        .expect("run scancel teardown script");
    assert!(
        output.status.success(),
        "teardown through scancel failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );

    let scancel_calls = fs::read_to_string(&scancel_log).expect("scancel log");
    assert!(
        scancel_calls.contains("--signal=TERM 77003.0"),
        "expected SIGTERM through scancel, got:\n{scancel_calls}"
    );
    assert!(
        scancel_calls.contains("--signal=KILL 77003.0"),
        "expected SIGKILL escalation through scancel, got:\n{scancel_calls}"
    );

    let state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/77003/state.json"))
            .expect("read state.json"),
    )
    .expect("parse state.json");
    assert_eq!(state["job_status"], "COMPLETED");
    assert_eq!(state["job_exit_code"], 0);
    let server_state = state["services"]
        .as_array()
        .expect("services array")
        .iter()
        .find(|s| s["service_name"] == "server")
        .expect("server state");
    assert_eq!(server_state["stop_reason"], "completed_trigger");
}

#[test]
fn write_host_facts_emits_allowlisted_host_json_without_gpu_uuids() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    // Fake nvidia-smi returning allowlisted fields AND verify we never ask for UUID/serial.
    let nvidia_args_log = tmpdir.path().join("nvidia-smi.args");
    write_executable(
        &bin_dir.join("nvidia-smi"),
        &format!(
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> '{}'\necho 'NVIDIA A100-SXM4-80GB, 550.90.07, 81920'\n",
            nvidia_args_log.display()
        ),
    );
    write_executable(
        &bin_dir.join("sinfo"),
        "#!/usr/bin/env bash\necho 'slurm 24.05.3'\n",
    );
    write_executable(
        &bin_dir.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );

    let mut svc = runtime_service();
    svc.execution = ExecutionSpec::Shell("echo ok".into());
    svc.working_dir = None;
    let plan = RuntimePlan {
        name: "host-facts-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![svc],
    };
    let script = render_script(&plan).expect("render script");
    let script_path = tmpdir.path().join("host-facts.sbatch");
    write_executable(&script_path, &script);

    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "78001")
        .env("SLURM_JOB_NODELIST", "gpu-node[01-02]")
        .env("SLURM_JOB_NUM_NODES", "2")
        .output()
        .expect("run host facts script");
    assert!(
        output.status.success(),
        "host facts script failed:\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let host_json_path = tmpdir.path().join(".hpc-compose/78001/host.json");
    assert!(host_json_path.exists(), "host.json must always be emitted");
    let raw = fs::read_to_string(&host_json_path).expect("read host.json");
    assert!(
        !raw.contains("uuid") && !raw.contains("serial"),
        "host.json must not include GPU UUIDs or serials: {raw}"
    );
    let facts: crate::job::HostFacts = serde_json::from_str(&raw).expect("parse HostFacts");
    assert_eq!(facts.schema_version, 1);
    assert_eq!(facts.nodelist.as_deref(), Some("gpu-node[01-02]"));
    assert_eq!(facts.node_count, Some(2));
    assert_eq!(facts.slurm_version.as_deref(), Some("slurm 24.05.3"));
    assert_eq!(facts.runtime_backend.as_deref(), Some("host"));
    assert_eq!(facts.gpus.len(), 1);
    assert_eq!(facts.gpus[0].name.as_deref(), Some("NVIDIA A100-SXM4-80GB"));
    assert_eq!(facts.gpus[0].driver_version.as_deref(), Some("550.90.07"));
    assert_eq!(facts.gpus[0].memory_total_mib, Some(81920));
    let logged_args = fs::read_to_string(&nvidia_args_log).expect("nvidia args");
    assert!(
        !logged_args.contains("uuid") && !logged_args.contains("serial"),
        "nvidia-smi query must not request uuid/serial: {logged_args}"
    );
}

#[test]
fn write_host_facts_labels_pyxis_enroot_version_without_double_prefix() {
    for (case_id, backend, bin_name, bin_script, expected_backend, expected_version) in [
        (
            "78021",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' '4.2.0'\n",
            "pyxis",
            Some("enroot 4.2.0"),
        ),
        (
            "78022",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' 'enroot 3.5.0'\n",
            "pyxis",
            Some("enroot 3.5.0"),
        ),
        (
            "78023",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' ''\n",
            "pyxis",
            None,
        ),
        (
            "78024",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' 'Enroot 4.2.0'\n",
            "pyxis",
            Some("Enroot 4.2.0"),
        ),
        (
            "78025",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' 'ENROOT 4.2.0'\n",
            "pyxis",
            Some("ENROOT 4.2.0"),
        ),
        (
            "78026",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' '  4.2.0  '\n",
            "pyxis",
            Some("enroot 4.2.0"),
        ),
        (
            "78027",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' '   '\n",
            "pyxis",
            None,
        ),
        (
            "78028",
            RuntimeBackend::Pyxis,
            "enroot",
            "#!/usr/bin/env bash\nprintf '%s\\n' 'enroot: fatal error reading config'\nexit 1\n",
            "pyxis",
            None,
        ),
        (
            "78029",
            RuntimeBackend::Apptainer,
            "apptainer",
            "#!/usr/bin/env bash\nprintf '%s\\n' 'apptainer version 1.3.4'\n",
            "apptainer",
            Some("apptainer version 1.3.4"),
        ),
        (
            "78030",
            RuntimeBackend::Apptainer,
            "apptainer",
            "#!/usr/bin/env bash\nprintf '%s\\n' '1.3.4'\n",
            "apptainer",
            Some("1.3.4"),
        ),
    ] {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let bin_dir = tmpdir.path().join("bin");
        fs::create_dir_all(&bin_dir).expect("bin dir");
        write_executable(&bin_dir.join(bin_name), bin_script);
        write_executable(&bin_dir.join("srun"), "#!/usr/bin/env bash\nexit 0\n");

        let svc = runtime_service();
        let plan = RuntimePlan {
            name: "runtime-host-facts".into(),
            cache_dir: tmpdir.path().join("cache"),
            runtime: RuntimeConfig {
                backend,
                ..RuntimeConfig::default()
            },
            slurm: SlurmConfig::default(),
            ordered_services: vec![svc],
        };
        let script = render_script(&plan).expect("render script");
        assert_bash_syntax(&script);
        let script_path = tmpdir.path().join("runtime-host-facts.sbatch");
        write_executable(&script_path, &script);

        let output = Command::new(bash_executable())
            .arg(&script_path)
            .current_dir(tmpdir.path())
            .env(
                "PATH",
                format!(
                    "{}:{}",
                    bin_dir.display(),
                    std::env::var("PATH").unwrap_or_default()
                ),
            )
            .env("SLURM_JOB_ID", case_id)
            .env("SLURM_JOB_NODELIST", "gpu-node01")
            .env("SLURM_JOB_NUM_NODES", "1")
            .output()
            .expect("run host facts script");
        assert!(
            output.status.success(),
            "host facts script failed for case {case_id}:\nstderr:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );

        let host_json_path = tmpdir
            .path()
            .join(format!(".hpc-compose/{case_id}/host.json"));
        let raw = fs::read_to_string(&host_json_path).expect("read host.json");
        let facts: crate::job::HostFacts = serde_json::from_str(&raw).expect("parse HostFacts");
        assert_eq!(facts.runtime_backend.as_deref(), Some(expected_backend));
        assert_eq!(
            facts.runtime_version.as_deref(),
            expected_version,
            "unexpected runtime_version for case {case_id}: {raw}"
        );
    }
}

#[test]
fn metrics_sampler_records_per_interval_coverage_jsonl_and_sticky_degraded_ticks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let meta = tmpdir.path().join("meta.json");
    let coverage = tmpdir.path().join("coverage.jsonl");
    let driver = format!(
        r#"
METRICS_META_FILE="{meta}"
COVERAGE_METRICS_FILE="{coverage}"
METRICS_INTERVAL_SECONDS=1
SAMPLER_PID=999
GPU_COLLECTOR_ENABLED=0
GPU_COLLECTOR_AVAILABLE=0
GPU_COLLECTOR_NOTE=""
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COVERAGE_SCOPE=unknown
GPU_COVERAGE_EXPECTED_NODES=2
GPU_COVERAGE_OBSERVED_NODES=0
GPU_COVERAGE_DEGRADED=0
GPU_COVERAGE_DEGRADED_TICKS=0
GPU_COVERAGE_FIRST_DEGRADED_REASON=""
GPU_COVERAGE_REASON=""
SLURM_COLLECTOR_ENABLED=0
SLURM_COLLECTOR_AVAILABLE=0
SLURM_COLLECTOR_NOTE=""
SLURM_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COLLECTOR_ENABLED=1
CPU_COLLECTOR_AVAILABLE=1
CPU_COLLECTOR_NOTE=""
CPU_COLLECTOR_LAST_SAMPLED_AT="2026-12-07T10:00:02Z"
CPU_COVERAGE_SCOPE=unknown
CPU_COVERAGE_EXPECTED_NODES=2
CPU_COVERAGE_OBSERVED_NODES=0
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_DEGRADED_TICKS=0
CPU_COVERAGE_FIRST_DEGRADED_REASON=""
CPU_COVERAGE_REASON=""
: > "$COVERAGE_METRICS_FILE"

record_cpu_coverage_tick "allocation" "2" "0" ""
record_cpu_coverage_tick "batch_node" "1" "1" "transient srun fanout hiccup"
record_cpu_coverage_tick "allocation" "2" "0" ""
write_metrics_meta
"#,
        meta = meta.display(),
        coverage = coverage.display(),
    );
    let output = run_metrics_bash(tmpdir.path(), &driver);
    assert!(
        output.status.success(),
        "coverage tick script failed:\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let events: Vec<crate::job::CoverageEvent> = fs::read_to_string(&coverage)
        .expect("read coverage.jsonl")
        .lines()
        .map(|line| serde_json::from_str(line).expect("parse CoverageEvent"))
        .collect();
    assert_eq!(events.len(), 3);
    assert!(!events[0].degraded);
    assert_eq!(events[0].observed_nodes, 2);
    assert!(events[1].degraded);
    assert_eq!(events[1].observed_nodes, 1);
    assert_eq!(
        events[1].reason.as_deref(),
        Some("transient srun fanout hiccup")
    );
    assert!(!events[2].degraded);
    assert_eq!(events[2].observed_nodes, 2);

    let meta_val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&meta).expect("read meta.json"))
            .expect("parse meta.json");
    let cpu_cov = &meta_val["collectors"][2]["coverage"];
    assert_eq!(cpu_cov["degraded"], true, "degraded must remain sticky");
    assert_eq!(cpu_cov["degraded_ticks"], 1);
    assert_eq!(
        cpu_cov["reason"], "transient srun fanout hiccup",
        "first degraded reason must be preserved across later healthy ticks"
    );
}

#[test]
fn live_slurm_control_restart_and_graceful_stop_collects_artifacts_and_writes_stopped() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    write_executable(
        &bin_dir.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );

    let launches_log = tmpdir.path().join("launches.log");
    let mut svc = runtime_service();
    svc.name = "worker".into();
    svc.execution = ExecutionSpec::Shell(format!(
        "echo started >> '{}' && echo 'result-ok' > \"$HPC_COMPOSE_JOB_DIR/out.txt\" && trap 'exit 0' TERM && while true; do sleep 0.05; done",
        launches_log.display()
    ));
    svc.working_dir = None;
    svc.volumes.clear();
    svc.readiness = None;

    let plan = RuntimePlan {
        name: "live-control-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            teardown_grace: Some(crate::spec::SpecDuration(2)),
            artifacts: Some(crate::spec::ArtifactsConfig {
                collect: crate::spec::ArtifactCollectPolicy::OnSuccess,
                paths: vec!["/hpc-compose/job/out.txt".into()],
                bundles: std::collections::BTreeMap::new(),
                export_dir: Some("results/${SLURM_JOB_ID}".into()),
                digests: true,
                digest_timeout: None,
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![svc],
    };
    let script = render_script(&plan).expect("render script");
    let script_path = tmpdir.path().join("control.sbatch");
    write_executable(&script_path, &script);

    let mut child = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "79001")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .spawn()
        .expect("spawn batch script");

    let job_root = tmpdir.path().join(".hpc-compose/79001");
    let control_dir = job_root.join("control");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !launches_log.exists()
        || fs::read_to_string(&launches_log)
            .unwrap_or_default()
            .lines()
            .count()
            < 1
    {
        assert!(
            std::time::Instant::now() < deadline,
            "service never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    // 1. Write a live restart request under $JOB_ROOT/control/restart/.
    let req = crate::runtime_control::write_restart_request(&control_dir, ["worker"])
        .expect("write restart request");
    while fs::read_to_string(&launches_log)
        .unwrap_or_default()
        .lines()
        .count()
        < 2
    {
        assert!(
            std::time::Instant::now() < deadline,
            "service never restarted"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(
        !req.exists(),
        "restart request file must be removed once consumed"
    );

    // 2. Write stop.request under $JOB_ROOT/control/stop.request.
    let stop_req =
        crate::runtime_control::write_graceful_stop_request(&control_dir).expect("write stop");
    let status = child.wait().expect("wait for graceful exit");
    assert!(
        status.success(),
        "graceful stop should exit 0, got {status}"
    );
    assert!(!stop_req.exists(), "stop.request must be consumed");
    assert!(
        control_dir.join("stopped").is_file(),
        "cleanup must write control/stopped completion marker"
    );

    let state: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(job_root.join("state.json")).expect("state"))
            .expect("parse state.json");
    assert_eq!(state["job_status"], "COMPLETED");
    assert_eq!(state["services"][0]["stop_reason"], "graceful_stop");
    assert_eq!(
        state["services"][0]["first_failure_exit_code"],
        serde_json::Value::Null
    );

    let manifest_path = job_root.join("artifacts/manifest.json");
    assert!(
        manifest_path.exists(),
        "graceful stop must allow collect_artifacts to run before exit"
    );
    let manifest: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&manifest_path).expect("manifest"))
            .expect("parse manifest");
    assert_eq!(manifest["job_outcome"], "success");
    assert!(
        manifest["copied_relative_paths"]
            .as_array()
            .expect("copied")
            .iter()
            .any(|p| p == "out.txt")
    );
}

#[test]
fn build_sibling_shell_step_args_supports_pyxis_apptainer_singularity_and_host() {
    use super::{SiblingShellRequest, build_sibling_shell_step_args};
    use std::path::Path;

    let mut svc = runtime_service();
    svc.name = "vllm".into();
    svc.runtime_image = PathBuf::from("/shared/cache/vllm-prepared.sqsh");
    svc.volumes = vec!["./data:/data:ro".into(), "/abs/weights:/weights:ro".into()];
    svc.working_dir = Some("/workspace".into());
    svc.environment = vec![("MODEL_ID".into(), "demo/model".into())];
    let extra_env = std::collections::BTreeMap::from([("DEBUG".into(), "1".into())]);
    let options = RenderOptions::default();

    // 1. Pyxis/Enroot
    let pyxis_rt = RuntimeConfig {
        backend: RuntimeBackend::Pyxis,
        ..RuntimeConfig::default()
    };
    let pyxis = build_sibling_shell_step_args(&SiblingShellRequest {
        job_id: "4242",
        compute_node: Some("gpu07"),
        service: &svc,
        runtime: &pyxis_rt,
        compose_dir: Path::new("/proj"),
        job_runtime_host_dir: Path::new("/proj/.hpc-compose/4242"),
        resume_host_dir: Some(Path::new("/shared/resume")),
        scratch_mount: None,
        attempt: None,
        is_resume: true,
        options: &options,
        allocation_gpu_requested: true,
        command: &[],
        extra_env: &extra_env,
    })
    .expect("sibling shell mounts");
    assert!(pyxis.args.contains(&"--jobid=4242".to_string()));
    assert!(pyxis.args.contains(&"--overlap".to_string()));
    assert!(pyxis.args.contains(&"--pty".to_string()));
    assert!(pyxis.args.contains(&"--nodelist=gpu07".to_string()));
    assert!(
        pyxis
            .args
            .contains(&"--container-image=/shared/cache/vllm-prepared.sqsh".to_string())
    );
    assert!(
        pyxis
            .args
            .contains(&"--container-workdir=/workspace".to_string())
    );
    assert!(
        pyxis
            .args
            .iter()
            .any(|a| a.starts_with("--container-mounts=")
                && a.contains("/proj/.hpc-compose/4242:/hpc-compose/job")
                && a.contains("/shared/resume:/hpc-compose/resume")
                && a.contains("/proj/data:/data:ro")
                && a.contains("/abs/weights:/weights:ro"))
    );
    assert_eq!(&pyxis.args[pyxis.args.len() - 2..], &["bash", "-l"]);
    assert_eq!(
        pyxis.env.get("MODEL_ID").map(String::as_str),
        Some("demo/model")
    );
    assert_eq!(pyxis.env.get("DEBUG").map(String::as_str), Some("1"));

    // 2. Apptainer
    let app_rt = RuntimeConfig {
        backend: RuntimeBackend::Apptainer,
        ..RuntimeConfig::default()
    };
    let cmd = vec!["python3".into(), "-c".into(), "print(1)".into()];
    let app = build_sibling_shell_step_args(&SiblingShellRequest {
        job_id: "4242",
        compute_node: Some("gpu07"),
        service: &svc,
        runtime: &app_rt,
        compose_dir: Path::new("/proj"),
        job_runtime_host_dir: Path::new("/proj/.hpc-compose/4242/attempts/2"),
        resume_host_dir: None,
        scratch_mount: Some((Path::new("/scratch/jobs/4242"), "/work")),
        attempt: Some(2),
        is_resume: true,
        options: &options,
        allocation_gpu_requested: true,
        command: &cmd,
        extra_env: &extra_env,
    })
    .expect("sibling shell mounts");
    assert!(app.args.contains(&"apptainer".to_string()));
    assert!(app.args.contains(&"exec".to_string()));
    assert!(app.args.contains(&"--nv".to_string()));
    assert!(app.args.contains(&"--pwd".to_string()));
    assert!(app.args.contains(&"/workspace".to_string()));
    assert!(app.args.iter().any(|a| {
        a.contains("/proj/.hpc-compose/4242/attempts/2:/hpc-compose/job")
            && a.contains("/scratch/jobs/4242:/work")
    }));
    assert_eq!(
        app.env.get("HPC_COMPOSE_ATTEMPT").map(String::as_str),
        Some("2")
    );
    assert_eq!(
        app.env.get("HPC_COMPOSE_IS_RESUME").map(String::as_str),
        Some("1")
    );
    assert_eq!(
        app.env.get("HPC_COMPOSE_SCRATCH_DIR").map(String::as_str),
        Some("/work")
    );
    assert_eq!(
        app.env.get("HPC_COMPOSE_JOB_DIR").map(String::as_str),
        Some("/hpc-compose/job")
    );
    assert!(app.args.ends_with(&cmd));

    // 3. Singularity
    let sing_rt = RuntimeConfig {
        backend: RuntimeBackend::Singularity,
        ..RuntimeConfig::default()
    };
    let sing = build_sibling_shell_step_args(&SiblingShellRequest {
        job_id: "4242",
        compute_node: None,
        service: &svc,
        runtime: &sing_rt,
        compose_dir: Path::new("/proj"),
        job_runtime_host_dir: Path::new("/proj/.hpc-compose/4242"),
        resume_host_dir: None,
        scratch_mount: None,
        attempt: None,
        is_resume: false,
        options: &options,
        allocation_gpu_requested: false,
        command: &[],
        extra_env: &extra_env,
    })
    .expect("sibling shell mounts");
    assert!(sing.args.contains(&"singularity".to_string()));
    assert!(!sing.args.contains(&"--nv".to_string()));

    // 4. Host
    let host_rt = RuntimeConfig {
        backend: RuntimeBackend::Host,
        ..RuntimeConfig::default()
    };
    let host = build_sibling_shell_step_args(&SiblingShellRequest {
        job_id: "4242",
        compute_node: Some("cpu01"),
        service: &svc,
        runtime: &host_rt,
        compose_dir: Path::new("/proj"),
        job_runtime_host_dir: Path::new("/proj/.hpc-compose/4242"),
        resume_host_dir: None,
        scratch_mount: None,
        attempt: None,
        is_resume: false,
        options: &options,
        allocation_gpu_requested: false,
        command: &cmd,
        extra_env: &extra_env,
    })
    .expect("sibling shell mounts");
    assert!(host.args.contains(&"--chdir=/workspace".to_string()));
    assert!(!host.args.iter().any(|a| a.contains("--container-image")));
    assert!(host.args.ends_with(&cmd));
}

#[test]
fn dependency_wait_polls_control_stop_and_restart_requests() {
    let mut server = runtime_service();
    server.name = "server".into();
    server.readiness = Some(ReadinessSpec::Sleep {
        duration: crate::spec::SpecDuration(30),
    });

    let mut worker = runtime_service();
    worker.name = "worker".into();
    worker.depends_on = vec![ServiceDependency {
        name: "server".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];

    let plan = RuntimePlan {
        name: "wait-control".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![server, worker],
    };
    let script = render_script(&plan).expect("render");
    assert_bash_syntax(&script);

    assert!(script.contains("CONTROL_STOP_REQUESTED=0"));
    assert!(script.contains("handle_control_stop_if_requested()"));
    assert!(script.contains("poll_wait_control()"));
    assert!(script.contains("poll_wait_control \"$name\" \"$pid\" || return 1"));
    assert!(script.contains("WAIT_HELPER_RESTARTED"));

    // Behavioral bash execution test: graceful stop written while wait_for_service_healthy
    // is blocked on a 30s sleep readiness probe exits 0 quickly with graceful_stop.
    let tmp = tempfile::tempdir().expect("tmp");
    let control_dir = tmp.path().join("control");
    let restart_dir = control_dir.join("restart");
    fs::create_dir_all(&restart_dir).expect("control dir");

    let mut harness = String::new();
    harness.push_str("#!/usr/bin/env bash\nset -euo pipefail\n");
    harness.push_str(&format!("CONTROL_DIR='{}'\n", control_dir.display()));
    harness.push_str("CONTROL_STOP_REQUESTED=0\nCONTROL_STOP_REQUEST_ID=\"\"\n");
    harness
        .push_str("WAIT_HELPER_EXITED=0\nWAIT_HELPER_EXIT_STATUS=\"\"\nWAIT_HELPER_RESTARTED=0\n");
    harness.push_str("declare -a SERVICE_PIDS=() SERVICE_HEALTHY=() SERVICE_COMPLETED_SUCCESSFULLY=() SERVICE_LAST_EXIT_CODE=() SERVICE_READY_AT=() SERVICE_FINISHED_AT=() SERVICE_STOP_REASON=() SERVICE_LAUNCH_FNS=()\n");
    harness.push_str("declare -A SERVICE_INDEX_BY_NAME=([server]=0)\n");
    harness.push_str("internal_poll_sleep() { sleep 0.05; }\n");
    harness.push_str("write_state_file() { :; }\n");
    harness.push_str(
        "signal_service_step() { kill -\"$2\" \"${SERVICE_PIDS[$1]}\" 2>/dev/null || true; }\n",
    );
    harness.push_str("reset_wait_helper_exit_state() { WAIT_HELPER_EXITED=0; WAIT_HELPER_EXIT_STATUS=\"\"; WAIT_HELPER_RESTARTED=0; }\n");
    harness.push_str("record_wait_helper_exit() { WAIT_HELPER_EXITED=1; WAIT_HELPER_EXIT_STATUS=0; wait \"$1\" || WAIT_HELPER_EXIT_STATUS=$?; }\n");
    harness.push_str("service_index_for() { printf '%s' \"${SERVICE_INDEX_BY_NAME[$1]}\"; }\n");
    harness.push_str("handle_service_exit() { return 1; }\n");
    harness.push_str("launch_server() { sleep 30 & SERVICE_PIDS[0]=$!; }\n");
    harness.push_str("SERVICE_LAUNCH_FNS[0]=launch_server\n");
    harness.push_str("cleanup() { local c=$?; for p in \"${SERVICE_PIDS[@]}\"; do [[ -n \"$p\" ]] && kill \"$p\" 2>/dev/null || true; done; printf 'code=%s reason=%s req=%s\\n' \"$c\" \"${SERVICE_STOP_REASON[0]:-}\" \"$CONTROL_STOP_REQUEST_ID\" > \"$CONTROL_DIR/result\"; }\n");
    harness.push_str("trap cleanup EXIT\n");

    let mut helpers = String::new();
    let features = super::features::ScriptFeatures::from_plan(&plan);
    super::readiness::render_readiness_helpers(&mut helpers);
    super::supervisor::render_monitor_helpers(&mut helpers, &features);
    harness.push_str(&helpers);
    harness.push_str("wait_until_server_ready() { wait_for_sleep \"$1\" \"$2\" 30; }\n");
    harness.push_str("launch_server\n");
    harness.push_str(
        "( sleep 0.15; printf 'request_id=stop-wait-1\\n' > \"$CONTROL_DIR/stop.request\" ) &\n",
    );
    harness.push_str("wait_for_service_healthy server worker wait_until_server_ready\n");

    let script_path = tmp.path().join("test-wait-control.sh");
    fs::write(&script_path, harness).expect("write harness");
    let out = Command::new(bash_executable())
        .arg(&script_path)
        .output()
        .expect("run bash");
    assert!(
        out.status.success(),
        "expected graceful stop during readiness wait to exit 0, stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let result = fs::read_to_string(control_dir.join("result")).expect("read result");
    assert_eq!(result.trim(), "code=0 reason=graceful_stop req=stop-wait-1");
}

#[test]
fn write_host_facts_emits_allowlisted_amd_rocm_and_nvidia_mig_without_uuids() {
    // 1. NVIDIA MIG GPU returning [N/A] total memory and Enabled MIG mode is preserved, not dropped.
    let tmp_mig = tempfile::tempdir().expect("tmp mig");
    let mig_bin = tmp_mig.path().join("bin");
    fs::create_dir_all(&mig_bin).expect("mig bin");
    write_executable(
        &mig_bin.join("nvidia-smi"),
        "#!/usr/bin/env bash\necho 'NVIDIA A100-SXM4-80GB, 550.90.07, [N/A], Enabled'\n",
    );
    write_executable(
        &mig_bin.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );
    let mut svc = runtime_service();
    svc.execution = ExecutionSpec::Shell("echo ok".into());
    svc.working_dir = None;
    let plan = RuntimePlan {
        name: "mig-host-facts".into(),
        cache_dir: tmp_mig.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![svc.clone()],
    };
    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    let script_path = tmp_mig.path().join("mig.sbatch");
    write_executable(&script_path, &script);
    let out = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmp_mig.path())
        .env(
            "PATH",
            format!(
                "{}:{}",
                mig_bin.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "78011")
        .output()
        .expect("run mig host facts");
    assert!(
        out.status.success(),
        "mig host facts failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let raw_mig =
        fs::read_to_string(tmp_mig.path().join(".hpc-compose/78011/host.json")).expect("host.json");
    let facts_mig: crate::job::HostFacts = serde_json::from_str(&raw_mig).expect("parse mig host");
    assert_eq!(facts_mig.gpus.len(), 1);
    assert_eq!(facts_mig.gpus[0].vendor.as_deref(), Some("nvidia"));
    assert_eq!(facts_mig.gpus[0].memory_total_mib, None);
    assert_eq!(facts_mig.gpus[0].mig_mode.as_deref(), Some("Enabled"));

    // 2. AMD ROCm fallback (rocm-smi only) emits strictly allowlisted fields with zero serials/UUIDs.
    let tmp_amd = tempfile::tempdir().expect("tmp amd");
    let amd_bin = tmp_amd.path().join("bin");
    fs::create_dir_all(&amd_bin).expect("amd bin");
    write_executable(
        &amd_bin.join("rocm-smi"),
        r#"#!/usr/bin/env bash
cat <<'JSON'
{
  "system": {"Driver version": "6.7.0"},
  "card0": {
    "Card Series": "AMD Instinct MI250X",
    "Unique ID": "0xdeadbeef12345678",
    "Serial Number": "SN-SECRET-9999",
    "VRAM Total Memory (B)": "68719476736"
  }
}
JSON
"#,
    );
    write_executable(
        &amd_bin.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );
    let amd_script_path = tmp_amd.path().join("amd.sbatch");
    write_executable(&amd_script_path, &script);
    let out_amd = Command::new(bash_executable())
        .arg(&amd_script_path)
        .current_dir(tmp_amd.path())
        .env("PATH", format!("{}:/usr/bin:/bin", amd_bin.display()))
        .env("SLURM_JOB_ID", "78012")
        .output()
        .expect("run amd host facts");
    assert!(
        out_amd.status.success(),
        "amd host facts failed: {}",
        String::from_utf8_lossy(&out_amd.stderr)
    );
    let raw_amd =
        fs::read_to_string(tmp_amd.path().join(".hpc-compose/78012/host.json")).expect("host.json");
    assert!(
        !raw_amd.contains("deadbeef") && !raw_amd.contains("SN-SECRET"),
        "AMD host.json must never leak serial or unique ID: {raw_amd}"
    );
    let facts_amd: crate::job::HostFacts = serde_json::from_str(&raw_amd).expect("parse amd host");
    assert_eq!(facts_amd.gpus.len(), 1);
    assert_eq!(facts_amd.gpus[0].vendor.as_deref(), Some("amd"));
    assert_eq!(
        facts_amd.gpus[0].name.as_deref(),
        Some("AMD Instinct MI250X")
    );
    assert_eq!(facts_amd.gpus[0].driver_version.as_deref(), Some("6.7.0"));
    assert_eq!(facts_amd.gpus[0].memory_total_mib, Some(65536));
}

#[test]
fn gpu_metrics_sampler_supports_nvidia_mig_amd_rocm_and_timeout_degradation() {
    // 1. NVIDIA MIG enumeration + physical board power row.
    let tmp = tempfile::tempdir().expect("tmp");
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).expect("bin");
    write_executable(
        &bin.join("nvidia-smi"),
        r#"#!/usr/bin/env bash
case "$*" in
  *"--query-gpu="*)
    echo "0, GPU-aaaa-0000, NVIDIA A100-SXM4-80GB, [N/A], [N/A], [N/A], [N/A], 42, 185.5, 400.0, Enabled"
    ;;
  "-L")
    echo "GPU 0: NVIDIA A100-SXM4-80GB (UUID: GPU-aaaa-0000)"
    echo "  MIG 3g.40gb     Device  0: (UUID: MIG-1111-0000)"
    echo "  MIG 3g.40gb     Device  1: (UUID: MIG-2222-0000)"
    ;;
  *"--query-compute-apps="*)
    echo "MIG-1111-0000, 12345, python, 20480"
    ;;
esac
"#,
    );
    let metrics_dir = tmp.path().join("metrics-mig");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let driver = format!(
        r#"
export PATH="{bin}:$PATH"
METRICS_DIR="{mdir}"
METRICS_META_FILE="{mdir}/meta.json"
GPU_METRICS_FILE="{mdir}/gpu.jsonl"
GPU_PROCESSES_FILE="{mdir}/gpu_processes.jsonl"
COVERAGE_METRICS_FILE="{mdir}/coverage.jsonl"
METRICS_INTERVAL_SECONDS=5
SAMPLER_PID=100
GPU_COLLECTOR_ENABLED=1
GPU_COLLECTOR_AVAILABLE=0
GPU_COLLECTOR_NOTE=""
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COVERAGE_SCOPE=unknown
GPU_COVERAGE_EXPECTED_NODES=1
GPU_COVERAGE_OBSERVED_NODES=0
GPU_COVERAGE_DEGRADED=0
GPU_COVERAGE_DEGRADED_TICKS=0
GPU_COVERAGE_REASON=""
SLURM_COLLECTOR_ENABLED=0
SLURM_COLLECTOR_AVAILABLE=0
SLURM_COLLECTOR_NOTE=""
SLURM_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COLLECTOR_ENABLED=0
CPU_COLLECTOR_AVAILABLE=0
CPU_COLLECTOR_NOTE=""
CPU_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COVERAGE_SCOPE=unknown
CPU_COVERAGE_EXPECTED_NODES=1
CPU_COVERAGE_OBSERVED_NODES=0
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_DEGRADED_TICKS=0
CPU_COVERAGE_REASON=""
GPU_WARNING_EMITTED=0
HPC_COMPOSE_GPU_SAMPLE_NODE=gpu01
: > "$GPU_METRICS_FILE"
: > "$GPU_PROCESSES_FILE"
: > "$COVERAGE_METRICS_FILE"
sample_gpu_metrics_current_node
"#,
        bin = bin.display(),
        mdir = metrics_dir.display()
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "MIG sampler failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let gpu_lines: Vec<serde_json::Value> = fs::read_to_string(metrics_dir.join("gpu.jsonl"))
        .expect("gpu.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json row"))
        .collect();
    assert_eq!(gpu_lines.len(), 3, "expected 1 physical + 2 MIG rows");
    assert_eq!(gpu_lines[0]["vendor"], "nvidia");
    assert_eq!(gpu_lines[0]["device_kind"], "physical");
    assert_eq!(gpu_lines[0]["power_draw_w"], "185.5");
    assert_eq!(gpu_lines[0]["utilization_gpu"], serde_json::Value::Null);
    assert_eq!(gpu_lines[1]["device_kind"], "mig");
    assert_eq!(gpu_lines[1]["parent_uuid"], "GPU-aaaa-0000");
    assert_eq!(gpu_lines[1]["mig_profile"], "3g.40gb");
    assert_eq!(gpu_lines[1]["uuid"], "MIG-1111-0000");
    assert_eq!(gpu_lines[1]["power_draw_w"], serde_json::Value::Null);
    assert_eq!(gpu_lines[2]["uuid"], "MIG-2222-0000");

    // 2. AMD ROCm (`rocm-smi`) sampling produces uniform `gpu.jsonl` rows.
    let tmp_rocm = tempfile::tempdir().expect("tmp rocm");
    let rocm_bin = tmp_rocm.path().join("bin");
    fs::create_dir_all(&rocm_bin).expect("rocm bin");
    write_executable(
        &rocm_bin.join("rocm-smi"),
        r#"#!/usr/bin/env bash
case "$*" in
  *"--showpids"*)
    echo '{"card0":{"PID4321":"python3, 1, 4294967296, 0, 0"}}'
    ;;
  *)
    cat <<'JSON'
{
  "card0": {
    "Card Series": "AMD Instinct MI300X",
    "GPU use (%)": "78",
    "GPU Memory Allocated (VRAM%)": "50",
    "VRAM Total Used Memory (B)": "34359738368",
    "VRAM Total Memory (B)": "68719476736",
    "Temperature (Sensor edge) (C)": "61.0",
    "Current Socket Graphics Package Power (W)": "312.5",
    "Max Graphics Package Power (W)": "750.0"
  }
}
JSON
    ;;
esac
"#,
    );
    let mdir_rocm = tmp_rocm.path().join("metrics-rocm");
    fs::create_dir_all(&mdir_rocm).expect("rocm dir");
    let driver_rocm = driver
        .replace(
            &format!("export PATH=\"{}:$PATH\"", bin.display()),
            &format!("export PATH=\"{}:/usr/bin:/bin\"", rocm_bin.display()),
        )
        .replace(
            &metrics_dir.display().to_string(),
            &mdir_rocm.display().to_string(),
        );
    let out_rocm = run_metrics_bash(tmp_rocm.path(), &driver_rocm);
    assert!(
        out_rocm.status.success(),
        "rocm-smi sampler failed: {}",
        String::from_utf8_lossy(&out_rocm.stderr)
    );
    let rocm_rows: Vec<serde_json::Value> = fs::read_to_string(mdir_rocm.join("gpu.jsonl"))
        .expect("rocm gpu.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid rocm json"))
        .collect();
    assert_eq!(rocm_rows.len(), 1);
    assert_eq!(rocm_rows[0]["collector"], "rocm-smi");
    assert_eq!(rocm_rows[0]["vendor"], "amd");
    assert_eq!(rocm_rows[0]["device_kind"], "physical");
    assert_eq!(rocm_rows[0]["name"], "AMD Instinct MI300X");
    assert_eq!(rocm_rows[0]["utilization_gpu"], "78");
    assert_eq!(rocm_rows[0]["memory_used_mib"], "32768");
    assert_eq!(rocm_rows[0]["memory_total_mib"], "65536");
    assert_eq!(rocm_rows[0]["power_draw_w"], "312.5");
    let rocm_procs = fs::read_to_string(mdir_rocm.join("gpu_processes.jsonl")).expect("rocm procs");
    assert!(rocm_procs.contains("\"collector\":\"rocm-smi\""));
    assert!(rocm_procs.contains("\"pid\":\"4321\""));

    // 3. Per-tick timeout (exit 124) records explicit `sampler_timeout` in coverage.jsonl.
    let tmp_to = tempfile::tempdir().expect("tmp timeout");
    let to_bin = tmp_to.path().join("bin");
    fs::create_dir_all(&to_bin).expect("to bin");
    write_executable(&to_bin.join("timeout"), "#!/usr/bin/env bash\nexit 124\n");
    write_executable(&to_bin.join("nvidia-smi"), "#!/usr/bin/env bash\nexit 0\n");
    let mdir_to = tmp_to.path().join("metrics-timeout");
    fs::create_dir_all(&mdir_to).expect("to dir");
    let driver_to = driver
        .replace(
            &format!("export PATH=\"{}:$PATH\"", bin.display()),
            &format!("export PATH=\"{}:/usr/bin:/bin\"", to_bin.display()),
        )
        .replace(
            &metrics_dir.display().to_string(),
            &mdir_to.display().to_string(),
        );
    let out_to = run_metrics_bash(tmp_to.path(), &driver_to);
    assert!(
        out_to.status.success(),
        "timeout sampler failed: {}",
        String::from_utf8_lossy(&out_to.stderr)
    );
    let cov = fs::read_to_string(mdir_to.join("coverage.jsonl")).expect("coverage.jsonl");
    assert!(
        cov.contains("\"degraded\":true") && cov.contains("\"reason\":\"sampler_timeout\""),
        "expected sampler_timeout in coverage.jsonl: {cov}"
    );
}

#[test]
fn gpu_sampler_falls_through_on_failing_nvidia_smi_and_preserves_empty_rocm_columns() {
    let tmp = tempfile::tempdir().expect("tmp");
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).expect("bin");

    // Failing `nvidia-smi` must fall through to `rocm-smi` (instead of dropping GPU telemetry).
    write_executable(
        &bin.join("nvidia-smi"),
        "#!/usr/bin/env bash\necho 'NVIDIA-SMI has failed' >&2\nexit 1\n",
    );
    // `rocm-smi` emits missing interior fields (`GPU use (%)`, `Temperature`) while
    // keeping `VRAM Total Used Memory (B)` and `Current Socket Graphics Package Power (W)`.
    // Because rows are emitted directly as JSONL without IFS=$'\t' collapsing,
    // later columns must NOT shift left!
    write_executable(
        &bin.join("rocm-smi"),
        r#"#!/usr/bin/env bash
case "$*" in
  *--showpids*)
    printf '%s\n' '{"system":{"PID 9001":"0, 4294967296"}}'
    ;;
  *)
    cat <<'JSON'
{
  "card0": {
    "Card series": "AMD Instinct MI250X",
    "Unique ID": "0xabcd",
    "VRAM Total Used Memory (B)": "17179869184",
    "VRAM Total Memory (B)": "68719476736",
    "Current Socket Graphics Package Power (W)": "215.0"
  }
}
JSON
    ;;
esac
"#,
    );

    let metrics_dir = tmp.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics");
    let mut plan = RuntimePlan {
        name: "rocm-fallback".into(),
        cache_dir: tmp.path().join("cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            metrics: Some(crate::spec::MetricsConfig {
                enabled: Some(true),
                interval: Some(crate::spec::SpecDuration(10)),
                collectors: vec![MetricsCollector::Gpu],
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };
    plan.ordered_services[0].execution = ExecutionSpec::Shell("true".into());
    let script = render_script(&plan).expect("render script");
    assert!(
        script.contains("run_with_budget_seconds"),
        "rendered script must include portable timeout fallback helper"
    );

    let driver = format!(
        r#"
export PATH="{bin}:/usr/bin:/bin"
METRICS_DIR="{mdir}"
METRICS_META_FILE="{mdir}/meta.json"
GPU_METRICS_FILE="{mdir}/gpu.jsonl"
GPU_PROCESSES_FILE="{mdir}/gpu_processes.jsonl"
COVERAGE_METRICS_FILE="{mdir}/coverage.jsonl"
METRICS_INTERVAL_SECONDS=10
SAMPLER_PID=100
GPU_COLLECTOR_ENABLED=1
GPU_COLLECTOR_AVAILABLE=0
GPU_COLLECTOR_NOTE=""
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COVERAGE_SCOPE=unknown
GPU_COVERAGE_EXPECTED_NODES=1
GPU_COVERAGE_OBSERVED_NODES=0
GPU_COVERAGE_DEGRADED=0
GPU_COVERAGE_DEGRADED_TICKS=0
GPU_COVERAGE_REASON=""
SLURM_COLLECTOR_ENABLED=0
SLURM_COLLECTOR_AVAILABLE=0
SLURM_COLLECTOR_NOTE=""
SLURM_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COLLECTOR_ENABLED=0
CPU_COLLECTOR_AVAILABLE=0
CPU_COLLECTOR_NOTE=""
CPU_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COVERAGE_SCOPE=unknown
CPU_COVERAGE_EXPECTED_NODES=1
CPU_COVERAGE_OBSERVED_NODES=0
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_DEGRADED_TICKS=0
CPU_COVERAGE_REASON=""
GPU_WARNING_EMITTED=0
HPC_COMPOSE_GPU_SAMPLE_NODE=gpu01
: > "$GPU_METRICS_FILE"
: > "$GPU_PROCESSES_FILE"
: > "$COVERAGE_METRICS_FILE"
sample_gpu_metrics_current_node
"#,
        bin = bin.display(),
        mdir = metrics_dir.display(),
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "fallback sampler failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rows: Vec<serde_json::Value> = fs::read_to_string(metrics_dir.join("gpu.jsonl"))
        .expect("gpu.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json"))
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["collector"], "rocm-smi");
    assert!(
        rows[0]["utilization_gpu"].is_null() || rows[0]["utilization_gpu"] == "",
        "unexpected utilization_gpu: {:?}",
        rows[0]
    );
    assert!(
        rows[0]["temperature_gpu"].is_null() || rows[0]["temperature_gpu"] == "",
        "unexpected temperature_gpu: {:?}",
        rows[0]
    );
    assert_eq!(rows[0]["memory_used_mib"], "16384");
    assert_eq!(rows[0]["memory_total_mib"], "65536");
    assert_eq!(rows[0]["power_draw_w"], "215.0");
}

#[test]
fn manual_restart_does_not_exhaust_max_restarts_and_unknown_service_records_skipped_ack() {
    let mut svc = runtime_service();
    svc.name = "api".into();
    svc.execution = ExecutionSpec::Shell("sleep 30".into());
    svc.failure_policy = ServiceFailurePolicy {
        mode: ServiceFailureMode::RestartOnFailure,
        max_restarts: 1,
        backoff_seconds: 0,
        window_seconds: 0,
        max_restarts_in_window: 0,
    };
    let plan = RuntimePlan {
        name: "restart-budget".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![svc],
    };
    let script = render_script(&plan).expect("render script");
    assert!(
        script.contains("SERVICE_FAILURE_RESTART_COUNT=("),
        "rendered script must separate failure restart budget from total restart count"
    );
    assert!(
        script.contains("ack_skipped=$(IFS=,; printf '%s' \"${skipped_services[*]:-}\")")
            && script.contains("skipped=%s"),
        "rendered supervisor ack must report skipped/unregistered services"
    );
    assert!(
        script.contains("rm -rf \"$CONTROL_DIR/restart\""),
        "supervisor bootstrap must clear stale restart control files"
    );
    assert!(
        script.contains("rm -f \"$CONTROL_DIR/stop.request\""),
        "supervisor bootstrap must clear stale stop.request files"
    );
}

#[test]
fn leaf_service_readiness_executes_and_sets_ready_at_without_dependents() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    let fake_srun = fake_bin.join("srun");
    fs::write(
        &fake_srun,
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    )
    .expect("write fake srun");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_srun, fs::Permissions::from_mode(0o755)).expect("chmod srun");
    }

    let mut svc = runtime_service();
    svc.working_dir = None;
    svc.name = "leaf".into();
    svc.source = crate::planner::ImageSource::Host;
    svc.execution = ExecutionSpec::Shell("echo READY; sleep 1".into());
    svc.readiness = Some(crate::spec::ReadinessSpec::Log {
        pattern: "READY".into(),
        timeout: Some(crate::spec::SpecDuration(5)),
    });
    let plan = RuntimePlan {
        name: "leaf-readiness".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![svc],
    };
    let script = render_script(&plan).expect("render script");
    assert!(script.contains("wait_for_service_readiness 'leaf' wait_until_leaf_ready"));

    let script_path = tmpdir.path().join("leaf.sbatch");
    fs::write(&script_path, &script).expect("write script");
    let mut path = std::ffi::OsString::from(&fake_bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());
    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env("PATH", path)
        .env("SLURM_JOB_ID", "91001")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.1")
        .output()
        .expect("run leaf script");
    assert!(
        output.status.success(),
        "leaf readiness script failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/91001/state.json"))
            .expect("read state.json"),
    )
    .expect("parse state.json");
    assert_eq!(state["job_status"], "COMPLETED");
    assert_eq!(state["lifecycle"], "terminal");
    assert_eq!(state["state_schema_version"], 1);
    assert!(state["job_started_at"].as_u64().is_some());
    assert!(state["job_finished_at"].as_u64().is_some());
    assert_eq!(state["services"][0]["healthy"], true);
    assert!(state["services"][0]["ready_at"].as_u64().is_some());
}

#[test]
fn leaf_service_readiness_timeout_fails_job_without_dependents() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    let fake_srun = fake_bin.join("srun");
    fs::write(
        &fake_srun,
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    )
    .expect("write fake srun");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_srun, fs::Permissions::from_mode(0o755)).expect("chmod srun");
    }

    let mut svc = runtime_service();
    svc.working_dir = None;
    svc.name = "leaf".into();
    svc.source = crate::planner::ImageSource::Host;
    svc.execution = ExecutionSpec::Shell("sleep 3".into());
    svc.readiness = Some(crate::spec::ReadinessSpec::Log {
        pattern: "NEVER_PRINTED".into(),
        timeout: Some(crate::spec::SpecDuration(1)),
    });
    let plan = RuntimePlan {
        name: "leaf-readiness-timeout".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![svc],
    };
    let script = render_script(&plan).expect("render script");
    let script_path = tmpdir.path().join("leaf-timeout.sbatch");
    fs::write(&script_path, &script).expect("write script");
    let mut path = std::ffi::OsString::from(&fake_bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());
    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env("PATH", path)
        .env("SLURM_JOB_ID", "91003")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.1")
        .output()
        .expect("run leaf timeout script");
    assert!(
        !output.status.success(),
        "leaf readiness timeout must fail job"
    );
    let state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/91003/state.json"))
            .expect("read state.json"),
    )
    .expect("parse state.json");
    assert_eq!(state["job_status"], "FAILED");
    assert_eq!(state["services"][0]["healthy"], false);
}

#[test]
fn cleanup_writes_terminal_status_once_after_stage_out_and_swaps_dir_symlinks_atomically() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    let fake_srun = fake_bin.join("srun");
    fs::write(
        &fake_srun,
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    )
    .expect("write fake srun");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&fake_srun, fs::Permissions::from_mode(0o755)).expect("chmod srun");
    }

    let mut svc = runtime_service();
    svc.working_dir = None;
    svc.name = "app".into();
    svc.source = crate::planner::ImageSource::Host;
    svc.execution = ExecutionSpec::Shell("echo ok".into());
    let slurm = SlurmConfig {
        stage_out: vec![crate::spec::StageOutConfig {
            from: tmpdir.path().join("missing-src").display().to_string(),
            to: tmpdir.path().join("stage-dest").display().to_string(),
            when: crate::spec::StageOutWhen::Always,
            mode: crate::spec::StageMode::Copy,
        }],
        ..SlurmConfig::default()
    };
    let plan = RuntimePlan {
        name: "monotonic-cleanup".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm,
        ordered_services: vec![svc],
    };
    let script = render_script(&plan).expect("render script");

    // Pre-create a stale control/stop.request to verify bootstrap clears it,
    // and wrap write_state_file to record every (lifecycle, job_status) pair.
    let job_root = tmpdir.path().join(".hpc-compose/91002");
    fs::create_dir_all(job_root.join("control")).expect("control dir");
    fs::write(job_root.join("control/stop.request"), "request_id=stale\n").expect("stale stop");
    let trace_path = tmpdir.path().join("state-trace.log");
    let instrumented = script.replacen(
        "  mv \"$tmp_state\" \"$STATE_FILE\"\n",
        &format!(
            "  mv \"$tmp_state\" \"$STATE_FILE\"\n  printf '%s|%s\\n' \"${{JOB_LIFECYCLE:-}}\" \"$JOB_STATUS\" >> '{}'\n",
            trace_path.display()
        ),
        1,
    );
    let script_path = tmpdir.path().join("monotonic.sbatch");
    fs::write(&script_path, instrumented).expect("write script");

    let mut path = std::ffi::OsString::from(&fake_bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());
    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env("PATH", path)
        .env("SLURM_JOB_ID", "91002")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.1")
        .output()
        .expect("run monotonic cleanup script");
    assert!(!output.status.success(), "stage_out failure must fail job");

    let trace = fs::read_to_string(&trace_path).expect("read state trace");
    let rows: Vec<&str> = trace.lines().collect();
    assert!(
        !rows.iter().any(|row| row.ends_with("|COMPLETED")),
        "state.json must never write COMPLETED before stage_out finishes; trace:\n{trace}"
    );
    assert!(
        rows.contains(&"stopping|RUNNING"),
        "expected stopping|RUNNING in trace:\n{trace}"
    );
    assert!(
        rows.contains(&"staging_out|RUNNING"),
        "expected staging_out|RUNNING in trace:\n{trace}"
    );
    assert_eq!(
        rows.last().copied(),
        Some("terminal|FAILED"),
        "expected single final terminal|FAILED; trace:\n{trace}"
    );

    // Also verify cross-platform atomic replace_with_symlink when replacing a
    // symlink pointing to an existing directory.
    let dir_a = tmpdir.path().join("attempts/0/logs");
    let dir_b = tmpdir.path().join("attempts/1/logs");
    fs::create_dir_all(&dir_a).expect("dir_a");
    fs::create_dir_all(&dir_b).expect("dir_b");
    let link_harness = format!(
        "#!/bin/bash\nset -euo pipefail\nreplace_with_symlink() {{\n  local link_path=$1\n  local target=$2\n  if [[ -d \"$link_path\" && ! -L \"$link_path\" ]]; then\n    rm -rf \"$link_path\"\n  fi\n  local tmp_link=\"${{link_path}}.tmp.${{BASHPID:-$$}}\"\n  rm -f \"$tmp_link\"\n  ln -s \"$target\" \"$tmp_link\"\n  if mv -Tf \"$tmp_link\" \"$link_path\" 2>/dev/null || mv -fh \"$tmp_link\" \"$link_path\" 2>/dev/null; then\n    return 0\n  fi\n  rm -f \"$tmp_link\"\n  ln -sfn \"$target\" \"$link_path\"\n}}\nreplace_with_symlink '{0}/logs' 'attempts/0/logs'\nreplace_with_symlink '{0}/logs' 'attempts/1/logs'\n",
        tmpdir.path().display()
    );
    let swap_out = Command::new(bash_executable())
        .arg("-c")
        .arg(&link_harness)
        .output()
        .expect("run symlink swap");
    assert!(
        swap_out.status.success(),
        "symlink swap failed: {}",
        String::from_utf8_lossy(&swap_out.stderr)
    );
    assert_eq!(
        fs::read_link(tmpdir.path().join("logs")).expect("read_link"),
        PathBuf::from("attempts/1/logs")
    );
}

#[test]
fn readiness_timeout_under_failure_policy_ignore_settles_once_without_supervisor_livelock() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    write_executable(
        &fake_bin.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );

    let mut sidecar = runtime_service();
    sidecar.working_dir = None;
    sidecar.volumes.clear();
    sidecar.name = "sidecar".into();
    sidecar.source = crate::planner::ImageSource::Host;
    sidecar.execution = ExecutionSpec::Shell("sleep 3".into());
    sidecar.failure_policy = ServiceFailurePolicy {
        mode: ServiceFailureMode::Ignore,
        ..ServiceFailurePolicy::default()
    };
    sidecar.readiness = Some(ReadinessSpec::Log {
        pattern: "NEVER_PRINTED".into(),
        timeout: Some(crate::spec::SpecDuration(1)),
    });

    let mut driver = runtime_service();
    driver.working_dir = None;
    driver.volumes.clear();
    driver.name = "driver".into();
    driver.source = crate::planner::ImageSource::Host;
    driver.execution = ExecutionSpec::Shell("sleep 2".into());
    driver.readiness = None;

    let plan = RuntimePlan {
        name: "ignore-readiness-settle".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            complete_on: Some(vec!["driver".into()]),
            teardown_grace: Some(crate::spec::SpecDuration(1)),
            ..SlurmConfig::default()
        },
        ordered_services: vec![sidecar, driver],
    };
    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    assert!(script.contains("SERVICE_READINESS_SETTLED[index]=\"1\""));
    assert!(script.contains("\"${SERVICE_READINESS_SETTLED[i]:-0}\" != \"1\""));

    let script_path = tmpdir.path().join("ignore-settle.sbatch");
    fs::write(&script_path, &script).expect("write script");
    let mut path = std::ffi::OsString::from(&fake_bin);
    path.push(":");
    path.push(std::env::var_os("PATH").unwrap_or_default());
    let output = Command::new(bash_executable())
        .arg(&script_path)
        .current_dir(tmpdir.path())
        .env("PATH", path)
        .env("SLURM_JOB_ID", "91010")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.1")
        .output()
        .expect("run script");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "ignore readiness timeout job failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        stderr
    );
    assert_eq!(
        stderr
            .matches("Service 'sidecar' timed out waiting for readiness; continuing because failure_policy is ignore")
            .count(),
        1,
        "readiness timeout warning must fire exactly once (no monitor_services re-wait livelock):\n{stderr}"
    );
    let state: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/91010/state.json"))
            .expect("read state.json"),
    )
    .expect("parse state.json");
    assert_eq!(state["job_status"], "COMPLETED");
    assert_eq!(state["services"][0]["healthy"], false);
}

#[test]
fn metrics_sampler_cycle_uses_unified_timestamp_across_gpu_cpu_and_coverage() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    // Sleep 2s inside nvidia-smi so a non-unified sampler would drift between
    // GPU sample start, GPU coverage emit, CPU sample start, and CPU coverage emit.
    write_executable(
        &fake_bin.join("nvidia-smi"),
        r#"#!/usr/bin/env bash
if [[ "$*" == *"--query-compute-apps"* ]]; then
  exit 0
fi
sleep 2
echo "0, GPU-aaaa-0000, NVIDIA H100, 75, 40, 12000, 81920, 52, 250.0, 700.0, Disabled"
"#,
    );

    let stat_file = tmpdir.path().join("proc-stat");
    let loadavg_file = tmpdir.path().join("proc-loadavg");
    fs::write(
        &stat_file,
        "cpu  100 0 100 700 100 0 0 0 0 0\ncpu0 100 0 100 700 100 0 0 0 0 0\n",
    )
    .expect("write stat");
    fs::write(&loadavg_file, "0.50 0.40 0.30 1/100 1234\n").expect("write loadavg");

    let metrics_dir = tmpdir.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let driver = format!(
        r#"
export PATH="{bin}:$PATH"
BACKEND=local
HPC_COMPOSE_NODE_COUNT=1
METRICS_DIR="{mdir}"
METRICS_META_FILE="{mdir}/meta.json"
GPU_METRICS_FILE="{mdir}/gpu.jsonl"
GPU_PROCESSES_FILE="{mdir}/gpu_processes.jsonl"
SLURM_METRICS_FILE="{mdir}/slurm.jsonl"
CPU_METRICS_FILE="{mdir}/cpu.jsonl"
COVERAGE_METRICS_FILE="{mdir}/coverage.jsonl"
STEP_MAP_FILE="{mdir}/steps.jsonl"
METRICS_INTERVAL_SECONDS=10
SAMPLER_PID=123
GPU_COLLECTOR_ENABLED=1
GPU_COLLECTOR_AVAILABLE=1
GPU_COLLECTOR_NOTE=""
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COVERAGE_SCOPE=unknown
GPU_COVERAGE_EXPECTED_NODES=1
GPU_COVERAGE_OBSERVED_NODES=0
GPU_COVERAGE_DEGRADED=0
GPU_COVERAGE_DEGRADED_TICKS=0
GPU_COVERAGE_FIRST_DEGRADED_REASON=""
GPU_COVERAGE_REASON=""
SLURM_COLLECTOR_ENABLED=0
SLURM_COLLECTOR_AVAILABLE=0
SLURM_COLLECTOR_NOTE=""
SLURM_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COLLECTOR_ENABLED=1
CPU_COLLECTOR_AVAILABLE=1
CPU_COLLECTOR_NOTE=""
CPU_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COVERAGE_SCOPE=unknown
CPU_COVERAGE_EXPECTED_NODES=1
CPU_COVERAGE_OBSERVED_NODES=0
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_DEGRADED_TICKS=0
CPU_COVERAGE_FIRST_DEGRADED_REASON=""
CPU_COVERAGE_REASON=""
GPU_WARNING_EMITTED=0
CPU_WARNING_EMITTED=0
SLURM_WARNING_EMITTED=0
STEPS_WARNING_EMITTED=0
LAST_STEP_MAP=""
HPC_COMPOSE_GPU_SAMPLE_NODE=gpu01
HPC_COMPOSE_CPU_SAMPLE_NODE=gpu01
HPC_COMPOSE_PROC_STAT_PATH="{stat}"
HPC_COMPOSE_PROC_LOADAVG_PATH="{loadavg}"
: > "$GPU_METRICS_FILE"
: > "$GPU_PROCESSES_FILE"
: > "$CPU_METRICS_FILE"
: > "$COVERAGE_METRICS_FILE"
sample_metrics_once
"#,
        bin = fake_bin.display(),
        mdir = metrics_dir.display(),
        stat = stat_file.display(),
        loadavg = loadavg_file.display(),
    );
    let output = run_metrics_bash(tmpdir.path(), &driver);
    assert!(
        output.status.success(),
        "sample_metrics_once failed:\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let gpu_rows: Vec<serde_json::Value> = fs::read_to_string(metrics_dir.join("gpu.jsonl"))
        .expect("gpu.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("gpu json"))
        .collect();
    let cpu_rows: Vec<serde_json::Value> = fs::read_to_string(metrics_dir.join("cpu.jsonl"))
        .expect("cpu.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("cpu json"))
        .collect();
    let cov_rows: Vec<crate::job::CoverageEvent> =
        fs::read_to_string(metrics_dir.join("coverage.jsonl"))
            .expect("coverage.jsonl")
            .lines()
            .map(|l| serde_json::from_str(l).expect("coverage json"))
            .collect();

    assert_eq!(gpu_rows.len(), 1);
    assert_eq!(cpu_rows.len(), 1);
    assert_eq!(cov_rows.len(), 2);
    let gpu_iso = gpu_rows[0]["sampled_at"].as_str().expect("gpu sampled_at");
    let cpu_iso = cpu_rows[0]["sampled_at"].as_str().expect("cpu sampled_at");
    assert_eq!(
        gpu_iso, cpu_iso,
        "GPU and CPU rows in the same cycle must share one sampled_at timestamp"
    );
    let cycle_epoch = crate::time_util::parse_rfc3339_utc_unix(gpu_iso).expect("parse rfc3339");
    assert_eq!(
        cov_rows[0].ts, cycle_epoch,
        "GPU coverage ts must equal cycle timestamp"
    );
    assert_eq!(
        cov_rows[1].ts, cycle_epoch,
        "CPU coverage ts must equal cycle timestamp"
    );
}

#[test]
fn phase_engine_handles_markers_chronologically_top_level_unrestricted_exit_octal_ts_and_log_cursors()
 {
    use crate::spec::{PhaseSpec, PhaseTriggerSpec};

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let phases_dir = tmpdir.path().join("phases");
    fs::create_dir_all(&phases_dir).expect("phases dir");
    let events_file = tmpdir.path().join("events.jsonl");
    let beta_log = tmpdir.path().join("beta.log");
    let gamma_log = tmpdir.path().join("gamma.log");
    let big_gamma_payload = tmpdir.path().join("gamma-burst.log");

    // Pre-generate a >300 KiB burst of non-matching lines followed by a skipped
    // `[hpc-compose] ` banner line and matching enter/exit lines in the same chunk.
    let mut burst = String::with_capacity(320_000);
    for idx in 0..7_000 {
        burst.push_str(&format!(
            "noise line {idx:06} padding-0123456789abcdef0123456789\n"
        ));
    }
    burst.push_str("[hpc-compose] GAMMA_GO\n");
    burst.push_str("GAMMA_GO\n");
    burst.push_str("GAMMA_END\n");
    fs::write(&big_gamma_payload, &burst).expect("write burst");

    let mk_phase = |name: &str,
                    track: Option<&str>,
                    enter: PhaseTriggerSpec,
                    exit: Option<PhaseTriggerSpec>| PhaseSpec {
        name: name.into(),
        track: track.map(str::to_string),
        enter,
        exit,
        min: None,
        expect: None,
        warn_after: None,
        expect_idle: Vec::new(),
        repeat: false,
        expect_count: None,
        watchdog: None,
    };

    let mut svc_beta = runtime_service();
    svc_beta.name = "beta_svc".into();
    let mut svc_gamma = runtime_service();
    svc_gamma.name = "gamma_svc".into();

    let plan = RuntimePlan {
        name: "phase-h12".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            phases: vec![
                mk_phase(
                    "alpha",
                    Some("t_alpha"),
                    PhaseTriggerSpec::Marker {
                        service: Some("srv_a".into()),
                    },
                    Some(PhaseTriggerSpec::Marker { service: None }),
                ),
                mk_phase(
                    "beta",
                    Some("t_beta"),
                    PhaseTriggerSpec::Marker { service: None },
                    Some(PhaseTriggerSpec::Log {
                        service: "beta_svc".into(),
                        pattern: "^DONE$".into(),
                    }),
                ),
                mk_phase(
                    "gamma",
                    Some("t_gamma"),
                    PhaseTriggerSpec::Log {
                        service: "gamma_svc".into(),
                        pattern: "^GAMMA_GO$".into(),
                    },
                    Some(PhaseTriggerSpec::Log {
                        service: "gamma_svc".into(),
                        pattern: "^GAMMA_END$".into(),
                    }),
                ),
            ],
            ..SlurmConfig::default()
        },
        ordered_services: vec![svc_beta, svc_gamma],
    };

    let full_script = render_script(&plan).expect("render full script");
    assert_bash_syntax(&full_script);

    let mut harness = String::from("#!/usr/bin/env bash\nset -euo pipefail\n");
    harness.push_str(include_str!("shell/json.bash"));
    harness.push('\n');
    harness.push_str("service_log_offset() { printf 'null'; }\n");
    harness.push_str(&format!("PHASES_DIR='{}'\n", phases_dir.display()));
    harness.push_str(&format!("EVENTS_FILE='{}'\n", events_file.display()));
    harness.push_str("SUPERVISOR_PID=$$\nATTEMPT=0\nEVENT_SEQ=0\nJOB_STARTED_AT=1700000000\n");
    harness
        .push_str("SERVICE_NAMES=()\nSERVICE_LOG_PATHS=()\ndeclare -A SERVICE_INDEX_BY_NAME=()\n");
    super::phases::render_phase_helpers(&mut harness, &plan);
    harness.push_str(&format!(
        r#"
: > "$EVENTS_FILE"
# 1. Empty marker_files and empty SERVICE_NAMES must not trip set -u.
poll_phase_markers 1700000010 1700000000
poll_phase_logs 1700000010 1700000000

# 2. Inactive log-only exit trigger cursor must baseline past pre-entry DONE lines.
SERVICE_NAMES=("beta_svc" "gamma_svc")
SERVICE_LOG_PATHS=("{beta_log}" "{gamma_log}")
SERVICE_INDEX_BY_NAME["beta_svc"]=0
SERVICE_INDEX_BY_NAME["gamma_svc"]=1
printf 'DONE\n' > "{beta_log}"
: > "{gamma_log}"
poll_phase_logs 1700000015 1700000010
[[ "${{PHASE_LOG_OFFSETS[beta_svc]:-0}}" == "5" ]] || {{ echo "expected baseline offset 5, got ${{PHASE_LOG_OFFSETS[beta_svc]:-0}}" >&2; exit 1; }}

printf '{{"phase":"beta","event":"enter","ts_unix":1700000016}}\n' > "$PHASES_DIR/beta_svc.jsonl"
poll_phase_markers 1700000020 1700000015
poll_phase_logs 1700000020 1700000015
[[ "${{PHASE_ACTIVE[1]}}" == "1" ]] || {{ echo "beta closed prematurely on pre-entry DONE" >&2; exit 1; }}
printf 'DONE\n' >> "{beta_log}"
poll_phase_logs 1700000025 1700000020
[[ "${{PHASE_ACTIVE[1]}}" == "0" ]] || {{ echo "beta failed to exit on post-entry DONE" >&2; exit 1; }}

# 3. Cross-file chronological ordering, octal leading-zero ts_unix, top-level JSON parsing,
#    and unrestricted exit: {{ type: marker }} from a different service file (`a_other.jsonl` < `srv_x5f_a.jsonl`).
printf '{{"phase":"alpha","event":"exit","ts_unix":1700000035}}\n' > "$PHASES_DIR/a_other.jsonl"
printf '{{"meta":{{"phase":"alpha","event":"exit","ts_unix":1700000099}},"phase":"alpha","event":"enter","ts_unix":01700000030}}\n' > "$PHASES_DIR/srv_x5f_a.jsonl"
poll_phase_markers 1700000040 1700000025
[[ "${{PHASE_ACTIVE[0]}}" == "0" ]] || {{ echo "alpha should have entered and exited chronologically" >&2; exit 1; }}

# 4. Chunked >256 KiB log scan with pre-filter grep and same-chunk enter+exit.
cat "{burst}" >> "{gamma_log}"
poll_phase_logs 1700000050 1700000040
[[ "${{PHASE_ACTIVE[2]}}" == "0" ]] || {{ echo "gamma should have entered and exited" >&2; exit 1; }}
"#,
        beta_log = beta_log.display(),
        gamma_log = gamma_log.display(),
        burst = big_gamma_payload.display(),
    ));

    let harness_path = tmpdir.path().join("phase-h12.sh");
    fs::write(&harness_path, &harness).expect("write harness");
    let out = Command::new(bash_executable())
        .arg(&harness_path)
        .output()
        .expect("run phase harness");
    assert!(
        out.status.success(),
        "phase harness failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );

    let events: Vec<serde_json::Value> = fs::read_to_string(&events_file)
        .expect("read events.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("parse event"))
        .collect();
    let pairs: Vec<(&str, &str, u64)> = events
        .iter()
        .map(|ev| {
            (
                ev["kind"].as_str().unwrap_or(""),
                ev["phase"].as_str().unwrap_or(""),
                ev["ts_unix"].as_u64().unwrap_or(0),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        vec![
            ("phase.entered", "beta", 1700000016),
            ("phase.exited", "beta", 1700000025),
            ("phase.entered", "alpha", 1700000030),
            ("phase.exited", "alpha", 1700000035),
            ("phase.entered", "gamma", 1700000050),
            ("phase.exited", "gamma", 1700000050),
        ],
        "unexpected phase events: {events:?}"
    );
    // No leftover temp scan files in phases_dir.
    let leftover_tmp: Vec<_> = fs::read_dir(&phases_dir)
        .expect("read phases_dir")
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().contains(".logscan."))
        .collect();
    assert!(
        leftover_tmp.is_empty(),
        "expected no leftover .logscan temp files: {leftover_tmp:?}"
    );
}

#[test]
fn phase_crash_and_cleanup_suppress_too_short_and_manual_restart_emits_service_exited() {
    use crate::spec::{PhaseServiceEvent, PhaseSpec, PhaseTriggerSpec};

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    write_executable(
        &fake_bin.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );
    let mut path_env = std::ffi::OsString::from(&fake_bin);
    path_env.push(":");
    path_env.push(std::env::var_os("PATH").unwrap_or_default());

    let mk_phase = |name: &str,
                    track: Option<&str>,
                    enter: PhaseTriggerSpec,
                    exit: Option<PhaseTriggerSpec>,
                    min_seconds: Option<u64>,
                    repeat: bool| PhaseSpec {
        name: name.into(),
        track: track.map(str::to_string),
        enter,
        exit,
        min: min_seconds.map(crate::spec::SpecDuration),
        expect: None,
        warn_after: None,
        expect_idle: Vec::new(),
        repeat,
        expect_count: None,
        watchdog: None,
    };

    // 1. Crashing service (status != 0) must suppress phase.too_short.
    let mut crash_svc = runtime_service();
    crash_svc.working_dir = None;
    crash_svc.volumes.clear();
    crash_svc.readiness = None;
    crash_svc.name = "worker".into();
    crash_svc.source = crate::planner::ImageSource::Host;
    crash_svc.execution = ExecutionSpec::Shell("exit 1".into());
    let crash_plan = RuntimePlan {
        name: "phase-crash".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            phases: vec![mk_phase(
                "work",
                None,
                PhaseTriggerSpec::Service {
                    service: "worker".into(),
                    on: PhaseServiceEvent::Started,
                },
                Some(PhaseTriggerSpec::Service {
                    service: "worker".into(),
                    on: PhaseServiceEvent::Exited,
                }),
                Some(60),
                false,
            )],
            ..SlurmConfig::default()
        },
        ordered_services: vec![crash_svc],
    };
    let crash_script = tmpdir.path().join("crash.sbatch");
    fs::write(&crash_script, render_script(&crash_plan).expect("render")).expect("write");
    let crash_out = Command::new(bash_executable())
        .arg(&crash_script)
        .current_dir(tmpdir.path())
        .env("PATH", &path_env)
        .env("SLURM_JOB_ID", "91011")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .output()
        .expect("run crash");
    assert!(!crash_out.status.success());
    let crash_events: Vec<serde_json::Value> =
        fs::read_to_string(tmpdir.path().join(".hpc-compose/91011/events.jsonl"))
            .expect("events")
            .lines()
            .map(|l| serde_json::from_str(l).expect("json"))
            .collect();
    assert!(
        crash_events
            .iter()
            .any(|e| e["kind"] == "phase.exited" && e["phase"] == "work"),
        "expected work phase.exited: {crash_events:?}"
    );
    assert!(
        !crash_events.iter().any(|e| e["kind"] == "phase.too_short"),
        "crashing service must not emit phase.too_short: {crash_events:?}"
    );

    // 2. Cleanup teardown (CLEANING_UP=1) must not spuriously fire `on: exited` phases.
    let mut sidecar = runtime_service();
    sidecar.working_dir = None;
    sidecar.volumes.clear();
    sidecar.readiness = None;
    sidecar.name = "sidecar".into();
    sidecar.source = crate::planner::ImageSource::Host;
    sidecar.execution =
        ExecutionSpec::Shell("trap 'exit 0' TERM; while true; do sleep 0.05; done".into());
    let mut failer = runtime_service();
    failer.working_dir = None;
    failer.volumes.clear();
    failer.readiness = None;
    failer.name = "failer".into();
    failer.source = crate::planner::ImageSource::Host;
    failer.execution = ExecutionSpec::Shell("sleep 0.2; exit 2".into());
    let cleanup_plan = RuntimePlan {
        name: "phase-cleanup".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            teardown_grace: Some(crate::spec::SpecDuration(1)),
            phases: vec![
                mk_phase(
                    "serving",
                    Some("svc"),
                    PhaseTriggerSpec::Service {
                        service: "sidecar".into(),
                        on: PhaseServiceEvent::Started,
                    },
                    Some(PhaseTriggerSpec::Service {
                        service: "sidecar".into(),
                        on: PhaseServiceEvent::Exited,
                    }),
                    Some(60),
                    false,
                ),
                mk_phase(
                    "after_sidecar",
                    Some("post"),
                    PhaseTriggerSpec::Service {
                        service: "sidecar".into(),
                        on: PhaseServiceEvent::Exited,
                    },
                    None,
                    None,
                    false,
                ),
            ],
            ..SlurmConfig::default()
        },
        ordered_services: vec![sidecar, failer],
    };
    let cleanup_script = tmpdir.path().join("cleanup.sbatch");
    fs::write(
        &cleanup_script,
        render_script(&cleanup_plan).expect("render"),
    )
    .expect("write");
    let cleanup_out = Command::new(bash_executable())
        .arg(&cleanup_script)
        .current_dir(tmpdir.path())
        .env("PATH", &path_env)
        .env("SLURM_JOB_ID", "91012")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .output()
        .expect("run cleanup");
    assert!(!cleanup_out.status.success());
    let cleanup_events: Vec<serde_json::Value> =
        fs::read_to_string(tmpdir.path().join(".hpc-compose/91012/events.jsonl"))
            .expect("events")
            .lines()
            .map(|l| serde_json::from_str(l).expect("json"))
            .collect();
    assert!(
        !cleanup_events
            .iter()
            .any(|e| e["kind"] == "phase.entered" && e["phase"] == "after_sidecar"),
        "teardown kill must not spuriously enter on: exited phase: {cleanup_events:?}"
    );
    assert!(
        cleanup_events.iter().any(|e| e["kind"] == "phase.exited"
            && e["phase"] == "serving"
            && e["trigger_type"] == "job_end"),
        "active phase must close via job_end during cleanup: {cleanup_events:?}"
    );
    assert!(
        !cleanup_events
            .iter()
            .any(|e| e["kind"] == "phase.too_short"),
        "failed cleanup must not emit phase.too_short: {cleanup_events:?}"
    );

    // 3. Manual restart must emit service.exited (before service.restarted) and suppress phase.too_short.
    let launches_log = tmpdir.path().join("restart-launches.log");
    let mut restartable = runtime_service();
    restartable.working_dir = None;
    restartable.volumes.clear();
    restartable.readiness = None;
    restartable.name = "worker".into();
    restartable.source = crate::planner::ImageSource::Host;
    restartable.execution = ExecutionSpec::Shell(format!(
        "echo started >> '{}' && trap 'exit 0' TERM && while true; do sleep 0.05; done",
        launches_log.display()
    ));
    let restart_plan = RuntimePlan {
        name: "manual-restart-events".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            teardown_grace: Some(crate::spec::SpecDuration(2)),
            phases: vec![mk_phase(
                "serving",
                None,
                PhaseTriggerSpec::Service {
                    service: "worker".into(),
                    on: PhaseServiceEvent::Started,
                },
                Some(PhaseTriggerSpec::Service {
                    service: "worker".into(),
                    on: PhaseServiceEvent::Exited,
                }),
                Some(60),
                true,
            )],
            ..SlurmConfig::default()
        },
        ordered_services: vec![restartable],
    };
    let restart_script = tmpdir.path().join("restart.sbatch");
    write_executable(
        &restart_script,
        &render_script(&restart_plan).expect("render"),
    );
    let mut child = Command::new(bash_executable())
        .arg(&restart_script)
        .current_dir(tmpdir.path())
        .env("PATH", &path_env)
        .env("SLURM_JOB_ID", "91013")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .spawn()
        .expect("spawn restart script");
    let job_root = tmpdir.path().join(".hpc-compose/91013");
    let control_dir = job_root.join("control");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while fs::read_to_string(&launches_log)
        .unwrap_or_default()
        .lines()
        .count()
        < 1
    {
        assert!(
            std::time::Instant::now() < deadline,
            "service never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let _ = crate::runtime_control::write_restart_request(&control_dir, ["worker"])
        .expect("write restart request");
    while fs::read_to_string(&launches_log)
        .unwrap_or_default()
        .lines()
        .count()
        < 2
    {
        assert!(
            std::time::Instant::now() < deadline,
            "service never restarted"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let _ = crate::runtime_control::write_graceful_stop_request(&control_dir).expect("write stop");
    let status = child.wait().expect("wait");
    assert!(status.success(), "graceful stop failed: {status}");

    let restart_events: Vec<serde_json::Value> = fs::read_to_string(job_root.join("events.jsonl"))
        .expect("events")
        .lines()
        .map(|l| serde_json::from_str(l).expect("json"))
        .collect();
    let started_pos = restart_events
        .iter()
        .position(|e| e["kind"] == "service.started" && e["service"] == "worker")
        .expect("service.started");
    let manual_exit_pos = restart_events
        .iter()
        .position(|e| {
            e["kind"] == "service.exited"
                && e["service"] == "worker"
                && e["stop_reason"] == "manual_restart"
        })
        .expect("manual restart service.exited");
    let restarted_pos = restart_events
        .iter()
        .position(|e| e["kind"] == "service.restarted" && e["service"] == "worker")
        .expect("service.restarted");
    assert!(
        started_pos < manual_exit_pos && manual_exit_pos < restarted_pos,
        "expected started < manual service.exited < service.restarted: {restart_events:?}"
    );
    assert!(
        !restart_events
            .iter()
            .any(|e| e["kind"] == "phase.too_short"),
        "manual restart must suppress phase.too_short: {restart_events:?}"
    );
}

#[test]
fn readiness_dash_pattern_resume_phases_symlink_and_non_resume_requeue_events() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let fake_bin = tmpdir.path().join("bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    write_executable(
        &fake_bin.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );
    let mut path_env = std::ffi::OsString::from(&fake_bin);
    path_env.push(":");
    path_env.push(std::env::var_os("PATH").unwrap_or_default());

    // 1. Readiness log pattern starting with `-` uses `--` and matches cleanly.
    let mut dash_svc = runtime_service();
    dash_svc.working_dir = None;
    dash_svc.volumes.clear();
    dash_svc.name = "app".into();
    dash_svc.source = crate::planner::ImageSource::Host;
    dash_svc.execution = ExecutionSpec::Shell("echo '---ready---'; sleep 0.2".into());
    dash_svc.readiness = Some(ReadinessSpec::Log {
        pattern: "---ready---".into(),
        timeout: Some(crate::spec::SpecDuration(5)),
    });
    let dash_plan = RuntimePlan {
        name: "dash-readiness".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig::default(),
        ordered_services: vec![dash_svc.clone()],
    };
    let dash_script_text = render_script(&dash_plan).expect("render dash script");
    let dash_script = tmpdir.path().join("dash.sbatch");
    fs::write(&dash_script, &dash_script_text).expect("write");

    // Run attempt 0, then requeue attempt 1 on the SAME non-resume SLURM_JOB_ID.
    for attempt in ["0", "1"] {
        let out = Command::new(bash_executable())
            .arg(&dash_script)
            .current_dir(tmpdir.path())
            .env("PATH", &path_env)
            .env("SLURM_JOB_ID", "91021")
            .env("SLURM_RESTART_COUNT", attempt)
            .env("SLURM_SUBMIT_DIR", tmpdir.path())
            .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
            .output()
            .expect("run non-resume attempt");
        assert!(
            out.status.success(),
            "attempt {attempt} failed:\nstderr:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let requeue_events: Vec<serde_json::Value> =
        fs::read_to_string(tmpdir.path().join(".hpc-compose/91021/events.jsonl"))
            .expect("read events.jsonl")
            .lines()
            .map(|l| serde_json::from_str(l).expect("parse event"))
            .collect();
    assert!(
        !requeue_events.is_empty() && requeue_events.iter().all(|e| e["attempt"] == 1),
        "non-resume requeue events.jsonl must not mix attempt 0 with attempt 1: {requeue_events:?}"
    );
    let seqs: Vec<u64> = requeue_events
        .iter()
        .map(|e| e["seq"].as_u64().expect("seq"))
        .collect();
    let expected_seqs: Vec<u64> = (1..=seqs.len() as u64).collect();
    assert_eq!(seqs, expected_seqs, "EVENT_SEQ must be strictly 1..N");
    assert!(
        requeue_events.iter().any(|e| e["kind"] == "job.requeued"),
        "expected job.requeued in attempt 1 events: {requeue_events:?}"
    );

    // 2. Resume-enabled job symlinks `$JOB_ROOT/phases` -> `attempts/$ATTEMPT/phases`.
    let resume_plan = RuntimePlan {
        name: "resume-phases-link".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            resume: Some(ResumeConfig {
                path: tmpdir.path().join("resume-dir").display().to_string(),
            }),
            ..SlurmConfig::default()
        },
        ordered_services: vec![dash_svc],
    };
    let resume_script_text = render_script(&resume_plan).expect("render resume script");
    assert!(
        resume_script_text
            .contains("replace_with_symlink \"$JOB_ROOT/phases\" \"$attempt_rel/phases\"")
    );
    let resume_script = tmpdir.path().join("resume.sbatch");
    fs::write(&resume_script, &resume_script_text).expect("write");
    let resume_out = Command::new(bash_executable())
        .arg(&resume_script)
        .current_dir(tmpdir.path())
        .env("PATH", &path_env)
        .env("SLURM_JOB_ID", "91022")
        .env("SLURM_RESTART_COUNT", "0")
        .env("SLURM_SUBMIT_DIR", tmpdir.path())
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .output()
        .expect("run resume script");
    assert!(
        resume_out.status.success(),
        "resume script failed:\nstderr:\n{}",
        String::from_utf8_lossy(&resume_out.stderr)
    );
    assert_eq!(
        fs::read_link(tmpdir.path().join(".hpc-compose/91022/phases")).expect("read_link phases"),
        PathBuf::from("attempts/0/phases")
    );
}

#[test]
fn render_signal_forwarding_guards_local_pid_teardown_and_cleanup_disarm() {
    let batch_script = render_script(&signal_plan(SlurmConfig {
        signal: Some(SignalConfig {
            name: SignalName::Usr1,
            at: crate::spec::SpecDuration(120),
            shell: SignalShellTarget::Batch,
        }),
        ..SlurmConfig::default()
    }))
    .expect("batch signal script");
    assert_bash_syntax(&batch_script);
    assert!(batch_script.contains("readonly SUPERVISOR_FORWARD_SIGNAL='USR1'\n"));
    assert!(batch_script.contains("  (( ${CLEANING_UP:-0} )) && return 0\n"));
    assert!(batch_script.contains("  local pid\n"));
    assert!(
        batch_script.contains("  for pid in \"${SERVICE_PIDS[@]+\"${SERVICE_PIDS[@]}\"}\"; do\n")
    );
    assert!(batch_script.contains(
        "  [[ -n \"${SUPERVISOR_FORWARD_SIGNAL:-}\" ]] && trap - \"$SUPERVISOR_FORWARD_SIGNAL\"\n"
    ));

    let default_script = render_script(&signal_plan(SlurmConfig::default())).expect("default");
    assert_bash_syntax(&default_script);
    assert!(default_script.contains("readonly SUPERVISOR_FORWARD_SIGNAL=''\n"));
}

#[test]
fn render_and_sibling_shell_preserve_relative_dot_and_parent_mounts() {
    let mut service = runtime_service();
    service.volumes = vec![".:/workspace".into(), "../shared:/shared".into()];
    let plan = RuntimePlan {
        name: "relative-mounts".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service.clone()],
    };

    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    assert!(
        script.contains("local -a service_mounts=('.:/workspace' '../shared:/shared')"),
        "expected preserved relative mounts in rendered script"
    );
    assert!(!script.contains("':/workspace'"));
    assert!(!script.contains("'shared:/shared'"));

    let job_root = PathBuf::from("/shared/runs/.hpc-compose/77");
    let invocation = build_sibling_shell_step_args(&SiblingShellRequest {
        job_id: "77",
        compute_node: Some("node01"),
        service: &service,
        runtime: &plan.runtime,
        compose_dir: std::path::Path::new("."),
        job_runtime_host_dir: &job_root,
        resume_host_dir: None,
        scratch_mount: None,
        attempt: None,
        is_resume: false,
        options: &RenderOptions::default(),
        allocation_gpu_requested: false,
        command: &[],
        extra_env: &BTreeMap::new(),
    })
    .expect("sibling shell args");
    let mounts_arg = invocation
        .args
        .iter()
        .find_map(|arg| arg.strip_prefix("--container-mounts="))
        .expect("container mounts");
    let mounts = mounts_arg.split(',').collect::<Vec<_>>();
    assert!(mounts.contains(&".:/workspace"), "mounts: {mounts:?}");
    assert!(mounts.contains(&"../shared:/shared"), "mounts: {mounts:?}");
    assert!(!mounts.contains(&":/workspace"), "mounts: {mounts:?}");
    assert!(!mounts.contains(&"shared:/shared"), "mounts: {mounts:?}");
}

#[test]
fn empty_array_expansions_are_guarded_under_set_u() {
    let mut service = runtime_service();
    service.volumes.clear();
    service.working_dir = None;
    service.execution = ExecutionSpec::ImageDefault;
    let plan = RuntimePlan {
        name: "empty-arrays".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    assert!(script.contains(
        "  for existing in \"${mount_destinations[@]+\"${mount_destinations[@]}\"}\"; do\n"
    ));
    assert!(script.contains(
        "  runtime_mounts=$(build_pyxis_mounts \"${service_mounts[@]+\"${service_mounts[@]}\"}\") || return $?\n"
    ));
    assert!(
        script.contains(
            "  for request_file in \"${request_files[@]+\"${request_files[@]}\"}\"; do\n"
        )
    );
    assert!(script.contains(
        "    for service_name in \"${requested_services[@]+\"${requested_services[@]}\"}\"; do\n"
    ));
    assert!(
        script.contains("    local -a runtime_cmd=(\"${service_cmd[@]+\"${service_cmd[@]}\"}\")\n")
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let control_dir = tmpdir.path().join("control");
    let restart_dir = control_dir.join("restart");
    fs::create_dir_all(&restart_dir).expect("restart dir");
    let mut harness = String::from("#!/bin/bash\nset -euo pipefail\n");
    super::runtime_env::render_mount_helpers(&mut harness);
    harness.push_str(include_str!("shell/restart.bash"));
    harness.push_str(&format!(
        r#"
JOB_TMP=/job
RESUME_ENABLED=0
HPC_COMPOSE_SERVICE_SCRATCH_ENABLED=0
service_mounts=()
mounts=$(build_pyxis_mounts "${{service_mounts[@]+"${{service_mounts[@]}}"}}")
[[ "$mounts" == *"/job:/hpc-compose/job"* ]]
CONTROL_DIR="{control_dir}"
process_dev_restart_requests
printf 'request_id=empty-req\n' > "$CONTROL_DIR/restart/empty.request"
process_dev_restart_requests
[[ -f "$CONTROL_DIR/restart/ack-empty-req" ]]
"#,
        control_dir = control_dir.display()
    ));
    let output = Command::new(bash_executable())
        .arg("-c")
        .arg(&harness)
        .output()
        .expect("run empty array harness");
    assert!(
        output.status.success(),
        "empty array harness failed:\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn wait_for_log_handles_missing_offset_key_cleanly_under_set_u() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let logfile = tmpdir.path().join("missing.log");
    fs::write(&logfile, "READY\n").expect("write log");

    let mut script = String::from("#!/bin/bash\nset -euo pipefail\n");
    script.push_str("WAIT_HELPER_EXITED=0\nWAIT_HELPER_EXIT_STATUS=\"\"\n");
    script.push_str(
        "reset_wait_helper_exit_state() { WAIT_HELPER_EXITED=0; WAIT_HELPER_EXIT_STATUS=\"\"; }\n",
    );
    script.push_str("record_wait_helper_exit() { :; }\n");
    script.push_str("declare -A SERVICE_LOG_START_OFFSETS=()\n");
    super::runtime_env::render_poll_sleep_helper(&mut script);
    super::readiness::render_readiness_helpers(&mut script);
    script.push_str(&format!(
        r#"
if wait_for_log "$$" "missing-svc" "{logfile}" "^READY$" 1; then
  exit 99
fi
echo "handled-cleanly"
"#,
        logfile = logfile.display()
    ));

    let output = Command::new(bash_executable())
        .arg("-c")
        .arg(&script)
        .output()
        .expect("run wait_for_log missing key test");
    assert!(
        output.status.success(),
        "wait_for_log should return 1 instead of crashing under set -u:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("handled-cleanly"),
        "expected caller to survive wait_for_log failure"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("Could not determine log start for service 'missing-svc'"),
        "expected explicit missing-offset error, got stderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn launch_service_and_register_service_propagate_setup_failures_under_if_or() {
    let mut service = runtime_service();
    service.readiness = Some(ReadinessSpec::Log {
        pattern: "^READY$".into(),
        timeout: Some(crate::spec::SpecDuration(10)),
    });
    service.placement = ServicePlacement {
        mode: ServicePlacementMode::Partitioned,
        nodes: 2,
        ntasks: None,
        ntasks_per_node: Some(2),
        pin_to_primary_node: false,
        node_indices: Some(vec![0, 1]),
        exclude_indices: vec![2],
        allow_overlap: false,
    };
    service.slurm.prologue = Some(ServiceHookSpec {
        context: ServiceHookContext::Host,
        script: "echo prologue".into(),
    });
    service.slurm.mpi = Some(MpiConfig {
        mpi_type: MpiType::new("pmix").expect("mpi type"),
        profile: None,
        implementation: None,
        expected_ranks: None,
        host_mpi: None,
    });
    let plan = RuntimePlan {
        name: "setup-guards".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(3),
            ..SlurmConfig::default()
        },
        ordered_services: vec![service],
    };

    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    for expected in [
        "record_service_log_start \"$service_name\" \"$logfile\" || return $?",
        "cat > \"$HOOKS_DIR/worker.host-prologue.sh\" <<'HPC_COMPOSE_HOOK_worker_HOST_PROLOGUE' || return $?",
        "runtime_mounts=$(build_pyxis_mounts \"${service_mounts[@]+\"${service_mounts[@]}\"}\") || return $?",
        "service_nodelist=$(nodes_for_indices \"${service_node_indices[@]+\"${service_node_indices[@]}\"}\") || return $?",
        "service_exclude_nodelist=$(nodes_for_indices \"${service_exclude_indices[@]+\"${service_exclude_indices[@]}\"}\") || return $?",
        "write_nodelist_file \"$service_nodelist_file\" \"$service_nodelist\" || return $?",
        "write_mpi_hostfile \"$dist_hostfile\" \"$service_nodelist\" \"$dist_nproc_per_node\" || return $?",
        "write_mpi_hostfile \"$mpi_hostfile\" \"$service_nodelist\" '2' || return $?",
        "write_state_file || return $?",
    ] {
        assert!(script.contains(expected), "missing guard: {expected}");
    }
    let reg_line = script
        .lines()
        .find(|line| line.trim_start().starts_with("register_service "))
        .expect("register_service line");
    assert!(
        reg_line.ends_with(" || return $?"),
        "expected register_service call to propagate failure: {reg_line}"
    );

    // Execute launch_worker inside an `||` list (disabling errexit) while
    // hook-file creation or build_pyxis_mounts fails; it must abort immediately
    // without registering or launching the service.
    let launch_fn = shell_function_definitions(&script, "launch_worker")[0];
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let harness = format!(
        r#"#!/bin/bash
set -euo pipefail
LOG_DIR="{root}/logs"
HOOKS_DIR="{root}/missing-parent/hooks"
ALLOCATION_DIR="{root}/allocation"
SERVICE_ALLOCATION_DIR="{root}/allocation"
SERVICE_NODELIST_DIR="{root}/allocation/service-nodelists"
DIST_HOSTFILE_DIR="{root}/allocation/dist"
MPI_HOSTFILE_DIR="{root}/allocation/mpi"
mkdir -p "$LOG_DIR" "$ALLOCATION_DIR" "$SERVICE_NODELIST_DIR" "$DIST_HOSTFILE_DIR" "$MPI_HOSTFILE_DIR"
declare -A SERVICE_INDEX_BY_NAME=()
declare -A SERVICE_LOG_START_OFFSETS=()
declare -A SERVICE_LOG_START_FINGERPRINTS=()
service_log_offset() {{ printf '0'; }}
service_log_prefix_fingerprint() {{ :; }}
record_service_log_start() {{ SERVICE_LOG_START_OFFSETS["$1"]=0; }}
build_pyxis_mounts() {{ echo "SHOULD_NOT_BUILD_MOUNTS" >&2; return 17; }}
register_service() {{ echo "SHOULD_NOT_REGISTER" >&2; return 0; }}
{launch_fn}
rc=0
launch_worker 2>/dev/null || rc=$?
[[ "$rc" != "0" ]] || {{ echo "expected hook cat failure under ||" >&2; exit 1; }}
HOOKS_DIR="{root}/hooks"
mkdir -p "$HOOKS_DIR"
build_pyxis_mounts() {{ return 17; }}
rc=0
launch_worker || rc=$?
[[ "$rc" == "17" ]] || {{ echo "expected rc=17, got $rc" >&2; exit 1; }}
"#,
        root = tmpdir.path().display()
    );
    let output = Command::new(bash_executable())
        .arg("-c")
        .arg(&harness)
        .output()
        .expect("run setup failure propagation test");
    assert!(
        output.status.success(),
        "setup failure propagation test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn stage_in_node_scripts_use_distinct_paths_for_filesystem_and_hf() {
    let plan = RuntimePlan {
        name: "distinct-stage-scripts".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            nodes: Some(2),
            scratch: Some(ScratchConfig {
                scope: crate::spec::ScratchScope::NodeLocal,
                base: "/scratch/jobs".into(),
                mount: "/work".into(),
                cleanup: ScratchCleanupPolicy::Always,
            }),
            stage_in: vec![
                StageInConfig {
                    from: Some("/shared/input".into()),
                    to: "/work/input".into(),
                    mode: StageMode::Copy,
                    hf: None,
                },
                StageInConfig {
                    from: None,
                    to: "/work/model".into(),
                    mode: StageMode::Copy,
                    hf: Some(crate::spec::HfStageSource {
                        repo: "org/model".into(),
                        revision: "abc1234def".into(),
                        kind: crate::spec::HfStageKind::Model,
                    }),
                },
            ],
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    assert!(script.contains("  local script_name=${1:-stage-in-node.sh}\n"));
    assert!(script.contains("  local script_path=\"$JOB_TMP/$script_name\"\n"));
    assert!(script.contains(
        "    stage_in_node_script=$(write_stage_in_node_script \"$script_name\") || return $?\n"
    ));
    assert!(script.contains("  stage_in_paths stage-in-hf-node.sh\n"));
}

#[test]
fn service_log_offset_returns_null_on_unreadable_or_failing_wc() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let logfile = tmpdir.path().join("app.log");
    fs::write(&logfile, "hello").expect("write log");

    let mut script = String::from("#!/bin/bash\nset -euo pipefail\n");
    script.push_str(include_str!("shell/events.bash"));
    script.push_str(&format!(
        r#"
[[ "$(service_log_offset "{missing}")" == "null" ]]
[[ "$(service_log_offset "{logfile}")" == "5" ]]
wc() {{ return 1; }}
[[ "$(service_log_offset "{logfile}")" == "null" ]]
"#,
        missing = tmpdir.path().join("no-such-file").display(),
        logfile = logfile.display()
    ));

    let output = Command::new(bash_executable())
        .arg("-c")
        .arg(&script)
        .output()
        .expect("run service_log_offset test");
    assert!(
        output.status.success(),
        "service_log_offset failed under set -euo pipefail:\nstderr:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn hf_stage_in_uses_cache_root_variable_when_cache_dir_is_relative() {
    let plan = RuntimePlan {
        name: "hf-relative-cache".into(),
        cache_dir: PathBuf::from(".cache/hpc-compose"),
        runtime: RuntimeConfig::default(),
        slurm: SlurmConfig {
            stage_in: vec![
                StageInConfig {
                    from: None,
                    to: "/models/llama".into(),
                    mode: StageMode::Copy,
                    hf: Some(crate::spec::HfStageSource {
                        repo: "meta-llama/Llama-3.1-8B".into(),
                        revision: "abc1234def".into(),
                        kind: crate::spec::HfStageKind::Model,
                    }),
                },
                StageInConfig {
                    from: None,
                    to: "/datasets/cifar10".into(),
                    mode: StageMode::Copy,
                    hf: Some(crate::spec::HfStageSource {
                        repo: "org/cifar10".into(),
                        revision: "v1".into(),
                        kind: crate::spec::HfStageKind::Dataset,
                    }),
                },
            ],
            ..SlurmConfig::default()
        },
        ordered_services: vec![runtime_service()],
    };

    let script = render_script(&plan).expect("render script");
    assert_bash_syntax(&script);
    assert!(script.contains("CACHE_ROOT='.cache/hpc-compose'\nCACHE_ROOT=\"$PWD/$CACHE_ROOT\"\n"));
    assert!(script.contains("  HF_STAGE_TARGET=\"$CACHE_ROOT/models/a6095d1e1fcefd51\"\n"));
    assert!(script.contains("  HF_STAGE_TARGET=\"$CACHE_ROOT/datasets/b54f97fdbdbf08d0\"\n"));
    assert!(!script.contains("HF_STAGE_TARGET='.cache/hpc-compose/"));
}

#[test]
fn teardown_and_monitor_declare_exact_locals() {
    let script = render_script(&signal_plan(SlurmConfig::default())).expect("render script");
    assert_bash_syntax(&script);
    assert!(script.contains("    local sid sname\n"));
    assert!(!script.contains("local line sid sname"));
    assert!(script.contains("monitor_services() {\n  local i\n  CONTROL_STOP_REQUESTED=0\n"));
}

#[test]
fn launch_subshell_exports_env_without_exec_env_argv_exposure() {
    let script = render_script(&signal_plan(SlurmConfig::default())).expect("render script");
    assert_bash_syntax(&script);
    assert!(script.contains("export -- \"${launch_env[@]}\"\n"));
    assert!(!script.contains("exec env \"${launch_env[@]}\""));
}

#[test]
fn runtime_isolation_read_only_and_at_launch_render_per_backend() {
    // Pyxis: --container-readonly, --no-container-mount-home, --no-container-remap-root
    let mut pyxis = signal_plan(SlurmConfig::default());
    pyxis.runtime.isolation = Some(crate::spec::RuntimeIsolationConfig {
        mount_home: Some(false),
        remap_root: Some(false),
    });
    pyxis.ordered_services[0].read_only = true;
    let pyxis_script = render_script(&pyxis).expect("pyxis render");
    assert_bash_syntax(&pyxis_script);
    assert!(
        pyxis_script.contains("--container-readonly"),
        "{pyxis_script}"
    );
    assert!(
        pyxis_script.contains("--no-container-mount-home"),
        "{pyxis_script}"
    );
    assert!(
        pyxis_script.contains("--no-container-remap-root"),
        "{pyxis_script}"
    );

    // Apptainer: --no-home (and no Pyxis flags)
    let mut sif = pyxis.clone();
    sif.runtime.backend = RuntimeBackend::Apptainer;
    let sif_script = render_script(&sif).expect("apptainer render");
    assert_bash_syntax(&sif_script);
    assert!(sif_script.contains("--no-home"), "{sif_script}");
    assert!(!sif_script.contains("--container-readonly"));
    assert!(!sif_script.contains("--no-container-remap-root"));

    // at_launch sha256sum guard when runtime.verify.at_launch is true and artifact exists
    let tmp = tempfile::tempdir().expect("tmpdir");
    let img = tmp.path().join("app.sqsh");
    fs::write(&img, b"pinned-image-bytes").expect("write sqsh");
    let expected_sha = crate::cache::sha256_artifact_file(&img).expect("sha");
    let mut at_launch = signal_plan(SlurmConfig::default());
    at_launch.ordered_services[0].runtime_image = img;
    at_launch.runtime.verify = Some(crate::spec::RuntimeVerifyConfig {
        policy: crate::trust::ContainerTrustPolicy::BlessedBase,
        at_launch: true,
        ..crate::spec::RuntimeVerifyConfig::default()
    });
    let guarded = render_script(&at_launch).expect("at_launch render");
    assert_bash_syntax(&guarded);
    assert!(
        guarded.contains(&expected_sha) && guarded.contains("sha256sum"),
        "at_launch must emit sha256sum guard: {guarded}"
    );
}

#[test]
fn at_launch_reuses_cached_artifact_sha256_when_size_and_mtime_match_and_rehashes_on_change() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let img = tmp.path().join("app.sqsh");
    fs::write(&img, b"unchanged-image-bytes").expect("write sqsh");
    let meta = fs::metadata(&img).expect("stat sqsh");
    let modified = meta
        .modified()
        .expect("mtime")
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix mtime");

    // Seed the digest cache sidecar with a sentinel 64-hex digest matching
    // `(path, size, mtime)` and Unix `(dev, ino, ctime)`. If `render_script`
    // skips disk hashing on a cache hit, the rendered script embeds this
    // sentinel digest instead of reading and re-hashing `app.sqsh`.
    let sentinel = "a".repeat(64);
    let cache_path = crate::tracked_paths::artifact_digest_cache_path(&img);
    let canonical = fs::canonicalize(&img).unwrap_or_else(|_| img.clone());
    let mut cache_json = serde_json::json!({
        "path": canonical.display().to_string(),
        "size_bytes": meta.len(),
        "mtime_secs": modified.as_secs(),
        "mtime_nanos": modified.subsec_nanos(),
        "sha256": sentinel,
    });
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        cache_json["dev"] = serde_json::json!(meta.dev());
        cache_json["ino"] = serde_json::json!(meta.ino());
        cache_json["ctime_secs"] = serde_json::json!(meta.ctime());
        cache_json["ctime_nanos"] = serde_json::json!(meta.ctime_nsec());
    }
    fs::write(&cache_path, cache_json.to_string()).expect("write digest cache");

    let mut plan = signal_plan(SlurmConfig::default());
    plan.ordered_services[0].runtime_image = img.clone();
    plan.runtime.verify = Some(crate::spec::RuntimeVerifyConfig {
        policy: crate::trust::ContainerTrustPolicy::BlessedBase,
        at_launch: true,
        ..crate::spec::RuntimeVerifyConfig::default()
    });
    let hit = render_script(&plan).expect("render with cache hit");
    assert!(
        hit.contains(&sentinel),
        "at_launch must reuse cached digest without re-hashing unchanged image"
    );

    // Changing the file size invalidates the cache and forces hashing from disk.
    fs::write(&img, b"changed-image-bytes-longer").expect("modify sqsh");
    let real_sha = crate::cache::sha256_artifact_file(&img).expect("real sha");
    assert_ne!(real_sha, sentinel);
    let miss = render_script(&plan).expect("render after file change");
    assert!(
        miss.contains(&real_sha) && !miss.contains(&sentinel),
        "at_launch must re-hash from disk when image size/mtime changes"
    );
}

#[test]
fn shell_json_escape_escapes_all_control_characters_and_amd_smi_reports_missing_python3() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_json = tmp.path().join("escaped.json");
    let driver = format!(
        r#"
raw=$'hello\x01\x08\x0c\x1b"world\\end\n\t'
esc=""
json_escape_into esc "$raw"
printf '{{"msg":"%s"}}\n' "$esc" > "{out}"
"#,
        out = out_json.display()
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "json_escape_into failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&out_json).expect("read escaped.json"))
            .expect("escaped output must be valid RFC 8259 JSON");
    assert_eq!(
        parsed["msg"].as_str(),
        Some("hello\u{0001}\u{0008}\u{000c}\u{001b}\"world\\end\n\t")
    );

    // When `amd-smi` exists but `python3` is missing from PATH, the sampler
    // must record "python3 missing" cleanly instead of silently dropping rows.
    let fake_bin = tmp.path().join("no-py-bin");
    fs::create_dir_all(&fake_bin).expect("fake bin");
    write_executable(
        &fake_bin.join("amd-smi"),
        "#!/usr/bin/env bash\necho '[]'\n",
    );
    let status_file = tmp.path().join("amd-status.txt");
    let gpu_out = tmp.path().join("gpu.jsonl");
    let proc_out = tmp.path().join("gpu_processes.jsonl");
    let driver_nopy = format!(
        r#"
PATH="{bin}"
rc=0
collect_node_gpu_metrics_amd_smi "2026-01-01T00:00:00Z" "node-01" "{gpu}" "{proc}" "{status}" || rc=$?
printf 'rc=%s\n' "$rc"
"#,
        bin = fake_bin.display(),
        gpu = gpu_out.display(),
        proc = proc_out.display(),
        status = status_file.display()
    );
    let nopy_out = run_metrics_bash(tmp.path(), &driver_nopy);
    assert!(nopy_out.status.success());
    assert!(String::from_utf8_lossy(&nopy_out.stdout).contains("rc=1"));
    let status_text = fs::read_to_string(&status_file).expect("status file");
    assert!(
        status_text.contains("python3 missing"),
        "expected explicit python3 missing diagnostic, got: {status_text}"
    );
}

#[test]
fn sampler_step_map_cadence_throttles_squeue_and_single_meta_write_per_tick() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).expect("bin");
    let squeue_log = tmp.path().join("squeue.calls");
    write_executable(
        &bin.join("squeue"),
        &format!(
            "#!/usr/bin/env bash\necho call >> '{}'\necho '999.0|hpc-compose:app'\n",
            squeue_log.display()
        ),
    );
    let mdir = tmp.path().join("metrics");
    fs::create_dir_all(&mdir).expect("metrics dir");
    let state_file = tmp.path().join("state.json");
    fs::write(
        &state_file,
        "{\n  \"state_schema_version\": 1,\n  \"revision\": 1\n}\n",
    )
    .expect("state");
    let driver = format!(
        r#"
export PATH="{bin}:$PATH"
SLURM_JOB_ID=999
STATE_FILE="{state}"
STEP_MAP_FILE="{mdir}/steps.jsonl"
GPU_COLLECTOR_ENABLED=1
LAST_STEP_MAP=""
LAST_STEP_MAP_AT=0
LAST_STEP_MAP_STATE_SIG=""
STEPS_WARNING_EMITTED=0
HPC_COMPOSE_STEP_MAP_INTERVAL_SECONDS=30
: > "$STEP_MAP_FILE"
# First tick calls squeue immediately.
capture_step_map "2026-01-01T00:00:00Z" 1000
# 5s later with unchanged state.json revision -> skipped.
capture_step_map "2026-01-01T00:00:05Z" 1005
# 10s later with unchanged state.json revision -> skipped.
capture_step_map "2026-01-01T00:00:10Z" 1010
# Service state changes (revision 2) -> immediate refresh.
printf '{{\n  "state_schema_version": 1,\n  "revision": 2\n}}\n' > "$STATE_FILE"
capture_step_map "2026-01-01T00:00:15Z" 1015
# 30s later -> periodic safety refresh.
capture_step_map "2026-01-01T00:00:45Z" 1045
"#,
        bin = bin.display(),
        state = state_file.display(),
        mdir = mdir.display(),
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "step map throttling failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let calls = fs::read_to_string(&squeue_log)
        .expect("squeue log")
        .lines()
        .count();
    assert_eq!(
        calls, 3,
        "expected exactly 3 squeue calls (initial, state revision change, 30s interval), got {calls}"
    );
}

#[test]
fn metrics_sampler_never_executes_job_tmp_files_and_parses_coverage_state_without_eval() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmp.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let sup_parent = tmp.path().join("sup-tmp");
    fs::create_dir_all(&sup_parent).expect("sup parent");
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).expect("bin");
    let canary = tmp.path().join("metachar-canary");

    // Fake srun streams stdin to bash -s -- on node01 (single-node fanout mock).
    write_executable(
        &bin.join("srun"),
        r#"#!/usr/bin/env bash
set -euo pipefail
while (( $# > 0 )); do
  case "$1" in
    --*) shift ;;
    *) break ;;
  esac
done
SLURMD_NODENAME=node01 exec "$@"
"#,
    );
    write_executable(
        &bin.join("nvidia-smi"),
        r#"#!/usr/bin/env bash
case "$*" in
  *--query-gpu=*)
    echo "0, GPU-1111, NVIDIA A100, 42, 18, 1024, 40960, 55, 120.0, 400.0, Disabled"
    ;;
  *--query-compute-apps=*)
    exit 0
    ;;
  *)
    echo "GPU0 X"
    ;;
esac
"#,
    );

    let driver = format!(
        r#"set -euo pipefail
export PATH="{bin}:$PATH"
export TMPDIR="{sup_parent}"
SLURM_JOB_ID=4411
BACKEND=slurm
HPC_COMPOSE_NODE_COUNT=2
METRICS_DIR="{mdir}"
METRICS_META_FILE="{mdir}/meta.json"
METRICS_DIAGNOSTICS_DIR="{mdir}/diagnostics"
GPU_METRICS_FILE="{mdir}/gpu.jsonl"
GPU_PROCESSES_FILE="{mdir}/gpu_processes.jsonl"
SLURM_METRICS_FILE="{mdir}/slurm.jsonl"
CPU_METRICS_FILE="{mdir}/cpu.jsonl"
COVERAGE_METRICS_FILE="{mdir}/coverage.jsonl"
STEP_MAP_FILE="{mdir}/steps.jsonl"
METRICS_INTERVAL_SECONDS=5
SAMPLER_PID=""
GPU_COLLECTOR_ENABLED=1
GPU_COLLECTOR_AVAILABLE=1
GPU_COLLECTOR_NOTE=""
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COVERAGE_SCOPE=unknown
GPU_COVERAGE_EXPECTED_NODES=2
GPU_COVERAGE_OBSERVED_NODES=0
GPU_COVERAGE_DEGRADED=0
GPU_COVERAGE_DEGRADED_TICKS=0
GPU_COVERAGE_TOTAL_TICKS=0
GPU_COVERAGE_CLEAN_STREAK=0
GPU_COVERAGE_CURRENTLY_DEGRADED=""
GPU_COVERAGE_FIRST_DEGRADED_REASON=""
GPU_COVERAGE_REASON=""
SLURM_COLLECTOR_ENABLED=0
SLURM_COLLECTOR_AVAILABLE=0
SLURM_COLLECTOR_NOTE=""
SLURM_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COLLECTOR_ENABLED=1
CPU_COLLECTOR_AVAILABLE=1
CPU_COLLECTOR_NOTE=""
CPU_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COVERAGE_SCOPE=unknown
CPU_COVERAGE_EXPECTED_NODES=2
CPU_COVERAGE_OBSERVED_NODES=0
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_DEGRADED_TICKS=0
CPU_COVERAGE_TOTAL_TICKS=0
CPU_COVERAGE_CLEAN_STREAK=0
CPU_COVERAGE_CURRENTLY_DEGRADED=""
CPU_COVERAGE_FIRST_DEGRADED_REASON=""
CPU_COVERAGE_REASON=""
GPU_WARNING_EMITTED=0
CPU_WARNING_EMITTED=0
SLURM_WARNING_EMITTED=0
STEPS_WARNING_EMITTED=0
METRICS_SUPERVISOR_DIR=""
: > "$GPU_METRICS_FILE"
: > "$GPU_PROCESSES_FILE"
: > "$CPU_METRICS_FILE"
: > "$COVERAGE_METRICS_FILE"
: > "$STEP_MAP_FILE"

# 1. persist_coverage_state stores .coverage.state outside $METRICS_DIR.
GPU_COVERAGE_TOTAL_TICKS=3
GPU_COVERAGE_DEGRADED_TICKS=1
GPU_COVERAGE_FIRST_DEGRADED_REASON="reason with spaces"
persist_coverage_state
[[ -n "$METRICS_SUPERVISOR_DIR" ]]
[[ "$METRICS_SUPERVISOR_DIR" != "$METRICS_DIR"* ]]
[[ -f "$METRICS_SUPERVISOR_DIR/.coverage.state" ]]
[[ ! -e "$METRICS_DIR/.coverage.state" ]]

# 2. Inject shell metacharacters into .coverage.state and verify load_coverage_state
# never executes them and rejects invalid numeric values / unknown keys.
cat > "$METRICS_SUPERVISOR_DIR/.coverage.state" <<'STATE'
PATH=/nonexistent/evil
GPU_COVERAGE_TOTAL_TICKS=08
GPU_COVERAGE_DEGRADED_TICKS=$(touch {canary})
GPU_COVERAGE_CLEAN_STREAK=2;touch {canary}
GPU_COVERAGE_CURRENTLY_DEGRADED=1
GPU_COVERAGE_FIRST_DEGRADED_REASON=$(touch {canary}) `touch {canary}` a=b
STATE
saved_path="$PATH"
GPU_COVERAGE_TOTAL_TICKS=99
GPU_COVERAGE_DEGRADED_TICKS=77
GPU_COVERAGE_CLEAN_STREAK=55
load_coverage_state
[[ "$PATH" == "$saved_path" ]]
[[ "$GPU_COVERAGE_TOTAL_TICKS" == "8" ]]
[[ "$GPU_COVERAGE_DEGRADED_TICKS" == "77" ]]
[[ "$GPU_COVERAGE_CLEAN_STREAK" == "55" ]]
[[ "$GPU_COVERAGE_CURRENTLY_DEGRADED" == "1" ]]
[[ "$GPU_COVERAGE_FIRST_DEGRADED_REASON" == '$(touch {canary}) `touch {canary}` a=b' ]]

# 3. Streamed multi-node GPU fanout and diagnostics execute without placing
# executable scripts under $METRICS_DIR.
sample_gpu_metrics_all_nodes "2026-01-01T00:00:00Z" 1700000000
capture_metrics_diagnostics
write_metrics_meta
"#,
        bin = bin.display(),
        sup_parent = sup_parent.display(),
        mdir = metrics_dir.display(),
        canary = canary.display(),
    );

    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "metrics hardening test failed:\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        !canary.exists(),
        "shell metacharacters in .coverage.state must never execute"
    );
    assert!(!metrics_dir.join(".coverage.state").exists());
    assert!(!metrics_dir.join("gpu-sample-node.sh").exists());
    assert!(!metrics_dir.join("cpu-sample-node.sh").exists());
    assert!(!metrics_dir.join("diagnostics-node.sh").exists());

    let gpu_jsonl = fs::read_to_string(metrics_dir.join("gpu.jsonl")).expect("read gpu.jsonl");
    assert!(
        gpu_jsonl.contains("\"uuid\":\"GPU-1111\""),
        "streamed multi-node GPU fanout should collect GPU sample: {gpu_jsonl}"
    );
    assert!(
        metrics_dir
            .join("diagnostics/nodes/node01/nvidia-smi-topo.txt")
            .is_file(),
        "streamed diagnostics node script should write per-node output"
    );
    let cov_bytes = fs::metadata(metrics_dir.join("coverage.jsonl"))
        .expect("stat coverage.jsonl")
        .len();
    assert!(cov_bytes > 0);
    let meta: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(metrics_dir.join("meta.json")).expect("meta"))
            .expect("parse meta.json");
    assert_eq!(meta["coverage_bytes"].as_u64(), Some(cov_bytes));
}

#[test]
fn metrics_sampler_loop_traps_sigterm_to_persist_in_flight_sample_and_wake_from_sleep() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let metrics_dir = tmp.path().join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let entered_marker = tmp.path().join("entered-sample");
    let finished_marker = tmp.path().join("finished-sample");

    let driver = format!(
        r#"set -euo pipefail
METRICS_DIR="{mdir}"
METRICS_SUPERVISOR_DIR="{sup}"
mkdir -p "$METRICS_SUPERVISOR_DIR"
METRICS_INTERVAL_SECONDS=0
GPU_COVERAGE_TOTAL_TICKS=0
GPU_COVERAGE_DEGRADED_TICKS=0
GPU_COVERAGE_CLEAN_STREAK=0
GPU_COVERAGE_CURRENTLY_DEGRADED=""
GPU_COVERAGE_FIRST_DEGRADED_REASON=""
CPU_COVERAGE_TOTAL_TICKS=0
CPU_COVERAGE_DEGRADED_TICKS=0
CPU_COVERAGE_CLEAN_STREAK=0
CPU_COVERAGE_CURRENTLY_DEGRADED=""
CPU_COVERAGE_FIRST_DEGRADED_REASON=""

# Override sample_metrics_once to simulate an in-flight tick that persists state.
sample_metrics_once() {{
  : > "{entered}"
  sleep 0.3
  GPU_COVERAGE_TOTAL_TICKS=4
  GPU_COVERAGE_DEGRADED_TICKS=2
  persist_coverage_state
  : > "{finished}"
}}

metrics_sampler_loop &
loop_pid=$!
for _ in $(seq 1 100); do
  [[ -f "{entered}" ]] && break
  sleep 0.02
done
[[ -f "{entered}" ]]
kill -TERM "$loop_pid"
wait "$loop_pid"
[[ -f "{finished}" ]]
load_coverage_state
[[ "$GPU_COVERAGE_TOTAL_TICKS" == "4" ]]
[[ "$GPU_COVERAGE_DEGRADED_TICKS" == "2" ]]

# Also verify SIGTERM wakes promptly during a long sleep interval.
METRICS_INTERVAL_SECONDS=30
sample_metrics_once() {{ :; }}
metrics_sampler_loop &
sleep_loop_pid=$!
sleep 0.1
kill -TERM "$sleep_loop_pid"
wait "$sleep_loop_pid"
"#,
        mdir = metrics_dir.display(),
        sup = tmp.path().join("sup").display(),
        entered = entered_marker.display(),
        finished = finished_marker.display(),
    );
    let start = std::time::Instant::now();
    let out = run_metrics_bash(tmp.path(), &driver);
    let elapsed = start.elapsed();
    assert!(
        out.status.success(),
        "SIGTERM sampler trap test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        elapsed.as_secs() < 5,
        "sampler loop should wake promptly on SIGTERM during 30s sleep (took {elapsed:?})"
    );
}

#[test]
fn json_helpers_escape_control_chars_without_local_shadowing_and_validate_numbers() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let out_json = tmp.path().join("json-checks.json");
    let driver = format!(
        r#"set -euo pipefail
raw=$'\e[31mx\x01\x1f'
e1=$(json_escape "$raw")
s1=$(json_string_or_null "$raw")
s2=""
json_string_or_null_into s2 "$raw"
n_na="" ; json_number_or_null_into n_na "N/A"
n_empty="" ; json_number_or_null_into n_empty ""
n_nan="" ; json_number_or_null_into n_nan "NaN"
n_octal="" ; json_number_or_null_into n_octal "08"
n_junk="" ; json_number_or_null_into n_junk "12abc"
n_zero="" ; json_number_or_null_into n_zero "0"
n_neg="" ; json_number_or_null_into n_neg "-42"
n_flt="" ; json_number_or_null_into n_flt "12.75"
n_sci="" ; json_number_or_null_into n_sci "1.5e-3"
printf '{{"e1":"%s","s1":%s,"s2":%s,"n_na":%s,"n_empty":%s,"n_nan":%s,"n_octal":%s,"n_junk":%s,"n_zero":%s,"n_neg":%s,"n_flt":%s,"n_sci":%s}}\n' \
  "$e1" "$s1" "$s2" "$n_na" "$n_empty" "$n_nan" "$n_octal" "$n_junk" "$n_zero" "$n_neg" "$n_flt" "$n_sci" > "{out}"
"#,
        out = out_json.display()
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "json helpers test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&out_json).expect("read json-checks"))
            .expect("must emit valid JSON");
    assert_eq!(val["e1"], "\u{001b}[31mx\u{0001}\u{001f}");
    assert_eq!(val["s1"], "\u{001b}[31mx\u{0001}\u{001f}");
    assert_eq!(val["s2"], "\u{001b}[31mx\u{0001}\u{001f}");
    assert_eq!(val["n_na"], serde_json::Value::Null);
    assert_eq!(val["n_empty"], serde_json::Value::Null);
    assert_eq!(val["n_nan"], serde_json::Value::Null);
    assert_eq!(val["n_octal"], serde_json::Value::Null);
    assert_eq!(val["n_junk"], serde_json::Value::Null);
    assert_eq!(val["n_zero"], 0);
    assert_eq!(val["n_neg"], -42);
    assert_eq!(val["n_flt"], 12.75);
    assert_eq!(val["n_sci"], 0.0015);
}

#[test]
fn metrics_timeout_and_step_map_handle_leading_zero_decimal_values() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).expect("bin");
    write_executable(
        &bin.join("squeue"),
        "#!/usr/bin/env bash\necho '123.0|hpc-compose:web'\n",
    );
    let step_map = tmp.path().join("steps.jsonl");
    let driver = format!(
        r#"set -euo pipefail
export PATH="{bin}:$PATH"
HPC_COMPOSE_METRICS_TIMEOUT_SECONDS=08
budget=""
metrics_tick_timeout_seconds_into budget
[[ "$budget" == "8" ]]

HPC_COMPOSE_METRICS_TIMEOUT_SECONDS=""
METRICS_INTERVAL_SECONDS=09
metrics_tick_timeout_seconds_into budget
[[ "$budget" == "8" ]]

# Exercise run_with_budget_seconds with leading-zero budget and stdin forwarding.
out_with_stdin=$(run_with_budget_seconds 08 bash -s -- "hello" <<'EOF'
echo "arg=$1"
EOF
)
[[ "$out_with_stdin" == "arg=hello" ]]

SLURM_JOB_ID=123
GPU_COLLECTOR_ENABLED=1
STEP_MAP_FILE="{step_map}"
STATE_FILE=""
LAST_STEP_MAP=""
LAST_STEP_MAP_AT=08
LAST_STEP_MAP_STATE_SIG=""
STEPS_WARNING_EMITTED=0
HPC_COMPOSE_STEP_MAP_INTERVAL_SECONDS=08
: > "$STEP_MAP_FILE"
capture_step_map "2026-01-01T00:00:00Z" 09
[[ ! -s "$STEP_MAP_FILE" ]]
capture_step_map "2026-01-01T00:00:10Z" 16
grep -q '"step_id":"123.0"' "$STEP_MAP_FILE"
"#,
        bin = bin.display(),
        step_map = step_map.display(),
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "leading-zero base-10 test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn amd_smi_rows_handles_units_fallbacks_sanitization_and_stderr_separation() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).expect("bin");
    let mdir = tmp.path().join("metrics");
    fs::create_dir_all(&mdir).expect("metrics");

    // 1. amd-smi with noisy stderr warnings, N/A fallback fields, NaN/Inf/bool values,
    // KB/GB/TB units, bare 512 KiB process VRAM, static UUID resolution over FD 4,
    // newline/CR/US sanitization, and non-numeric PID rejection.
    write_executable(
        &bin.join("amd-smi"),
        r#"#!/usr/bin/env bash
case "$1" in
  metric)
    echo "WARNING: libdrm driver notice" >&2
    cat <<'JSON'
[
  {
    "gpu": 0,
    "uuid": "N/A",
    "usage": {"gfx_activity": {"value": "NaN", "unit": "%"}, "umc_activity": {"value": true, "unit": "%"}},
    "mem_usage": {"used_vram": {"value": "2048", "unit": "KB"}, "total_vram": {"value": "N/A", "unit": "MB"}},
    "temperature": {"edge": {"value": "N/A", "unit": "C"}, "hotspot": {"value": 68, "unit": "C"}},
    "power": {"average_socket_power": {"value": "N/A", "unit": "W"}, "socket_power": {"value": 245.5, "unit": "W"}, "power_limit": {"value": "Infinity", "unit": "W"}, "max_socket_power": {"value": 750, "unit": "W"}}
  },
  {
    "gpu": 1,
    "usage": {"gfx_activity": {"value": 50, "unit": "%"}},
    "mem_usage": {"used_vram": {"value": 1, "unit": "TB"}, "total_vram": {"value": 2, "unit": "TIB"}},
    "temperature": {"edge": {"value": 55, "unit": "C"}},
    "power": {"average_socket_power": {"value": 300, "unit": "W"}, "power_limit": {"value": 700, "unit": "W"}}
  }
]
JSON
    ;;
  static)
    cat <<'JSON'
[
  {"gpu": 0, "uuid": "AMD-UUID-0000", "asic": {"market_name": "AMD Instinct MI300X"}, "vram": {"size": {"value": 192, "unit": "GB"}}},
  {"gpu": 1, "uuid": "AMD-UUID-0001", "asic": {"market_name": "AMD Instinct MI300X"}, "vram": {"size": {"value": 192, "unit": "GIB"}}}
]
JSON
    ;;
  process)
    cat <<'JSON'
[
  {
    "gpu": 0,
    "process_list": [
      {"process_info": {"pid": 1234, "name": "train\nworker\r\u001f0", "memory_usage": {"vram_mem": 524288}}},
      {"process_info": {"pid": 5678, "name": "eval", "memory_usage": {"vram_mem": {"value": "4096", "unit": "KB"}}}},
      {"process_info": {"pid": "../1", "name": "traversal", "memory_usage": {"vram_mem": 1048576}}},
      {"process_info": {"pid": true, "name": "boolpid", "memory_usage": {"vram_mem": 1048576}}}
    ]
  }
]
JSON
    ;;
esac
"#,
    );

    let driver = format!(
        r#"set -euo pipefail
export PATH="{bin}:/usr/bin:/bin"
gpu_out="{mdir}/gpu.jsonl"
proc_out="{mdir}/gpu_processes.jsonl"
status_file="{mdir}/status.txt"
: > "$gpu_out"
: > "$proc_out"
collect_node_gpu_metrics_amd_smi "2026-01-01T00:00:00Z" "amd01" "$gpu_out" "$proc_out" "$status_file"
"#,
        bin = bin.display(),
        mdir = mdir.display(),
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "amd-smi hardened test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let gpu_rows: Vec<serde_json::Value> = fs::read_to_string(mdir.join("gpu.jsonl"))
        .expect("gpu.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid gpu json"))
        .collect();
    assert_eq!(gpu_rows.len(), 2);
    assert_eq!(gpu_rows[0]["uuid"], "AMD-UUID-0000");
    assert_eq!(gpu_rows[0]["utilization_gpu"], serde_json::Value::Null);
    assert_eq!(gpu_rows[0]["utilization_memory"], serde_json::Value::Null);
    assert_eq!(gpu_rows[0]["memory_used_mib"], "2");
    assert_eq!(gpu_rows[0]["memory_total_mib"], "196608");
    assert_eq!(gpu_rows[0]["temperature_c"], "68");
    assert_eq!(gpu_rows[0]["power_draw_w"], "245.50");
    assert_eq!(gpu_rows[0]["power_limit_w"], "750");
    assert_eq!(gpu_rows[1]["memory_used_mib"], "1048576");
    assert_eq!(gpu_rows[1]["memory_total_mib"], "2097152");

    let proc_rows: Vec<serde_json::Value> = fs::read_to_string(mdir.join("gpu_processes.jsonl"))
        .expect("gpu_processes.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid proc json"))
        .collect();
    assert_eq!(
        proc_rows.len(),
        2,
        "non-numeric PIDs must be dropped: {proc_rows:?}"
    );
    assert_eq!(proc_rows[0]["gpu_uuid"], "AMD-UUID-0000");
    assert_eq!(proc_rows[0]["pid"], "1234");
    assert_eq!(proc_rows[0]["process_name"], "train worker  0");
    assert_eq!(
        proc_rows[0]["used_memory_mib"], "0",
        "bare 512 KiB must convert as bytes to 0 MiB"
    );
    assert_eq!(proc_rows[1]["pid"], "5678");
    assert_eq!(proc_rows[1]["used_memory_mib"], "4");

    // 2. rocm-smi with noisy stderr warnings, N/A fallback, and comma-containing process names.
    let rocm_bin = tmp.path().join("rocm-bin");
    fs::create_dir_all(&rocm_bin).expect("rocm bin");
    write_executable(
        &rocm_bin.join("rocm-smi"),
        r#"#!/usr/bin/env bash
echo "WARNING: rocm-smi stderr banner" >&2
case "$*" in
  *--showpids*)
    cat <<'JSON'
{
  "card0": {
    "PID4321": "worker,v2, 1, 4294967296, 0, 0",
    "PID4322": "a,b, 1, 2097152"
  }
}
JSON
    ;;
  *)
    cat <<'JSON'
{
  "card0": {
    "Card Series": "N/A",
    "Card Model": "AMD Instinct MI250X",
    "GPU use (%)": "N/A",
    "VRAM Total Used Memory (B)": "1073741824",
    "VRAM Total Memory (B)": "68719476736",
    "Temperature (Sensor edge) (C)": "N/A",
    "Temperature (Sensor junction) (C)": "71.5",
    "Current Socket Graphics Package Power (W)": "NaN",
    "Average Graphics Package Power (W)": "220.5"
  }
}
JSON
    ;;
esac
"#,
    );
    let rocm_dir = tmp.path().join("rocm-metrics");
    fs::create_dir_all(&rocm_dir).expect("rocm dir");
    let rocm_driver = format!(
        r#"set -euo pipefail
export PATH="{bin}:/usr/bin:/bin"
gpu_out="{mdir}/gpu.jsonl"
proc_out="{mdir}/gpu_processes.jsonl"
status_file="{mdir}/status.txt"
: > "$gpu_out"
: > "$proc_out"
collect_node_gpu_metrics_rocm_smi "2026-01-01T00:00:00Z" "rocm01" "$gpu_out" "$proc_out" "$status_file"
"#,
        bin = rocm_bin.display(),
        mdir = rocm_dir.display(),
    );
    let rocm_out = run_metrics_bash(tmp.path(), &rocm_driver);
    assert!(
        rocm_out.status.success(),
        "rocm-smi hardened test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&rocm_out.stderr)
    );
    let rocm_gpu: serde_json::Value = serde_json::from_str(
        fs::read_to_string(rocm_dir.join("gpu.jsonl"))
            .expect("rocm gpu.jsonl")
            .trim(),
    )
    .expect("valid rocm gpu json");
    assert_eq!(rocm_gpu["name"], "AMD Instinct MI250X");
    assert_eq!(rocm_gpu["utilization_gpu"], serde_json::Value::Null);
    assert_eq!(rocm_gpu["temperature_c"], "71.5");
    assert_eq!(rocm_gpu["power_draw_w"], "220.5");

    let rocm_procs: Vec<serde_json::Value> =
        fs::read_to_string(rocm_dir.join("gpu_processes.jsonl"))
            .expect("rocm proc jsonl")
            .lines()
            .map(|l| serde_json::from_str(l).expect("valid rocm proc json"))
            .collect();
    assert_eq!(rocm_procs.len(), 2);
    assert_eq!(rocm_procs[0]["process_name"], "worker,v2");
    assert_eq!(rocm_procs[0]["used_memory_mib"], "4096");
    assert_eq!(rocm_procs[1]["process_name"], "a,b");
    assert_eq!(rocm_procs[1]["used_memory_mib"], "2");

    // 3. nvidia-smi with noisy stderr warnings must not corrupt CSV output.
    let nv_bin = tmp.path().join("nv-bin");
    fs::create_dir_all(&nv_bin).expect("nv bin");
    write_executable(
        &nv_bin.join("nvidia-smi"),
        r#"#!/usr/bin/env bash
echo "WARNING: persistence mode disabled" >&2
case "$*" in
  *--query-gpu=*)
    echo "0, GPU-9999, NVIDIA H100, 88, 60, 20480, 81920, 62, 410.0, 700.0, Disabled"
    ;;
  *--query-compute-apps=*)
    echo "GPU-9999, 7777, python3, 20480"
    ;;
esac
"#,
    );
    let nv_dir = tmp.path().join("nv-metrics");
    fs::create_dir_all(&nv_dir).expect("nv dir");
    let nv_driver = format!(
        r#"set -euo pipefail
export PATH="{bin}:/usr/bin:/bin"
gpu_out="{mdir}/gpu.jsonl"
proc_out="{mdir}/gpu_processes.jsonl"
status_file="{mdir}/status.txt"
: > "$gpu_out"
: > "$proc_out"
collect_node_gpu_metrics_nvidia "2026-01-01T00:00:00Z" "nv01" "$gpu_out" "$proc_out" "$status_file"
"#,
        bin = nv_bin.display(),
        mdir = nv_dir.display(),
    );
    let nv_out = run_metrics_bash(tmp.path(), &nv_driver);
    assert!(
        nv_out.status.success(),
        "nvidia-smi stderr separation test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&nv_out.stderr)
    );
    let nv_rows: Vec<serde_json::Value> = fs::read_to_string(nv_dir.join("gpu.jsonl"))
        .expect("nv gpu.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid nv gpu json"))
        .collect();
    assert_eq!(nv_rows.len(), 1);
    assert_eq!(nv_rows[0]["uuid"], "GPU-9999");
    let nv_procs: Vec<serde_json::Value> = fs::read_to_string(nv_dir.join("gpu_processes.jsonl"))
        .expect("nv proc jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid nv proc json"))
        .collect();
    assert_eq!(nv_procs.len(), 1);
    assert_eq!(nv_procs[0]["pid"], "7777");
}

#[test]
fn sstat_malformed_row_preserves_prior_valid_rows_in_same_tick() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let bin = tmp.path().join("bin");
    fs::create_dir_all(&bin).expect("bin");
    write_executable(
        &bin.join("sstat"),
        "#!/usr/bin/env bash\nprintf 'JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve\\n999.0|2|00:01:00|1024K|2048K|cpu=00:01:00\\ncorrupt-line-only-two|fields\\n'\n",
    );
    let mdir = tmp.path().join("metrics");
    fs::create_dir_all(&mdir).expect("metrics dir");
    let driver = format!(
        r#"set -euo pipefail
export PATH="{bin}:$PATH"
SLURM_JOB_ID=999
METRICS_DIR="{mdir}"
METRICS_META_FILE="{mdir}/meta.json"
SLURM_METRICS_FILE="{mdir}/slurm.jsonl"
COVERAGE_METRICS_FILE="{mdir}/coverage.jsonl"
METRICS_INTERVAL_SECONDS=5
SAMPLER_PID=""
GPU_COLLECTOR_ENABLED=0
GPU_COLLECTOR_AVAILABLE=0
GPU_COLLECTOR_NOTE=""
GPU_COLLECTOR_LAST_SAMPLED_AT=""
GPU_COVERAGE_SCOPE=unknown
GPU_COVERAGE_EXPECTED_NODES=1
GPU_COVERAGE_OBSERVED_NODES=0
GPU_COVERAGE_DEGRADED=0
GPU_COVERAGE_DEGRADED_TICKS=0
GPU_COVERAGE_REASON=""
SLURM_COLLECTOR_ENABLED=1
SLURM_COLLECTOR_AVAILABLE=1
SLURM_COLLECTOR_NOTE=""
SLURM_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COLLECTOR_ENABLED=0
CPU_COLLECTOR_AVAILABLE=0
CPU_COLLECTOR_NOTE=""
CPU_COLLECTOR_LAST_SAMPLED_AT=""
CPU_COVERAGE_SCOPE=unknown
CPU_COVERAGE_EXPECTED_NODES=1
CPU_COVERAGE_OBSERVED_NODES=0
CPU_COVERAGE_DEGRADED=0
CPU_COVERAGE_DEGRADED_TICKS=0
CPU_COVERAGE_REASON=""
SLURM_WARNING_EMITTED=0
: > "$SLURM_METRICS_FILE"
: > "$COVERAGE_METRICS_FILE"
sample_slurm_metrics "2026-01-01T00:00:00Z"
[[ "$SLURM_COLLECTOR_AVAILABLE" == "0" ]]
[[ "$SLURM_COLLECTOR_NOTE" == *"malformed sstat output"* ]]
"#,
        bin = bin.display(),
        mdir = mdir.display(),
    );
    let out = run_metrics_bash(tmp.path(), &driver);
    assert!(
        out.status.success(),
        "sstat flush test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let rows: Vec<serde_json::Value> = fs::read_to_string(mdir.join("slurm.jsonl"))
        .expect("read slurm.jsonl")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid slurm json"))
        .collect();
    assert_eq!(rows.len(), 1, "prior valid sstat row must be flushed");
    assert_eq!(rows[0]["step_id"], "999.0");
    assert_eq!(rows[0]["max_rss"], "2048K");
}

#[test]
fn phase_log_poller_matches_triggers_in_chunks_containing_nul_bytes() {
    use crate::spec::{PhaseSpec, PhaseTriggerSpec};

    let tmp = tempfile::tempdir().expect("tmpdir");
    let phases_dir = tmp.path().join("phases");
    fs::create_dir_all(&phases_dir).expect("phases dir");
    let events_file = tmp.path().join("events.jsonl");
    let svc_log = tmp.path().join("app.log");
    fs::write(&svc_log, b"binary\x00prefix\nPHASE_START\n").expect("write log with NUL");

    let mut svc = runtime_service();
    svc.name = "app".into();
    let plan = RuntimePlan {
        name: "phase-nul".into(),
        cache_dir: tmp.path().join("cache"),
        runtime: RuntimeConfig {
            backend: RuntimeBackend::Host,
            ..RuntimeConfig::default()
        },
        slurm: SlurmConfig {
            phases: vec![PhaseSpec {
                name: "compute".into(),
                track: None,
                enter: PhaseTriggerSpec::Log {
                    service: "app".into(),
                    pattern: "^PHASE_START$".into(),
                },
                exit: None,
                min: None,
                expect: None,
                warn_after: None,
                expect_idle: Vec::new(),
                repeat: false,
                expect_count: None,
                watchdog: None,
            }],
            ..SlurmConfig::default()
        },
        ordered_services: vec![svc],
    };

    let mut harness = String::from("#!/usr/bin/env bash\nset -euo pipefail\n");
    harness.push_str(include_str!("shell/json.bash"));
    harness.push('\n');
    harness.push_str("service_log_offset() { printf 'null'; }\n");
    harness.push_str(&format!("PHASES_DIR='{}'\n", phases_dir.display()));
    harness.push_str(&format!("EVENTS_FILE='{}'\n", events_file.display()));
    harness.push_str("SUPERVISOR_PID=$$\nATTEMPT=0\nEVENT_SEQ=0\nJOB_STARTED_AT=1700000000\n");
    harness.push_str("SERVICE_NAMES=(\"app\")\n");
    harness.push_str(&format!("SERVICE_LOG_PATHS=('{}')\n", svc_log.display()));
    harness.push_str("declare -A SERVICE_INDEX_BY_NAME=([app]=0)\n");
    super::phases::render_phase_helpers(&mut harness, &plan);
    harness.push_str(
        r#"
: > "$EVENTS_FILE"
poll_phase_logs 1700000010 1700000000
[[ "${PHASE_ACTIVE[0]}" == "1" ]]
"#,
    );
    let script_path = tmp.path().join("phase-nul.sh");
    fs::write(&script_path, &harness).expect("write harness");
    let out = Command::new(bash_executable())
        .arg(&script_path)
        .output()
        .expect("run phase nul harness");
    assert!(
        out.status.success(),
        "phase_log NUL byte test failed:\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let events = fs::read_to_string(&events_file).expect("read events");
    assert!(
        events.contains("\"kind\":\"phase.entered\"") && events.contains("\"phase\":\"compute\""),
        "expected phase.entered after NUL byte in log chunk: {events}"
    );
}

#[test]
fn artifact_manifest_handles_empty_arrays_under_strict_nounset() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let job_tmp = tmp.path().join("job");
    let artifacts_dir = job_tmp.join("artifacts");
    let payload_dir = artifacts_dir.join("payload");
    let manifest = artifacts_dir.join("manifest.json");
    fs::create_dir_all(&job_tmp).expect("job tmp");

    let mut script = String::from("#!/usr/bin/env bash\nset -euo pipefail\n");
    script.push_str(include_str!("shell/json.bash"));
    script.push('\n');
    render_artifact_helpers(&mut script);
    script.push_str(&format!(
        r#"
SLURM_JOB_ID=555
JOB_TMP="{job_tmp}"
ARTIFACTS_DIR="{artifacts_dir}"
ARTIFACTS_PAYLOAD_DIR="{payload_dir}"
ARTIFACTS_MANIFEST_FILE="{manifest}"
ARTIFACTS_COLLECT_POLICY=always
ARTIFACTS_DIGESTS_ENABLED=0
RESUME_ENABLED=0
ARTIFACT_BUNDLE_NAMES=("default")
ARTIFACT_PATTERN_BUNDLES=("default")
ARTIFACT_SOURCE_PATTERNS=("/hpc-compose/job/missing/*.pt")
collect_artifacts 0
"#,
        job_tmp = job_tmp.display(),
        artifacts_dir = artifacts_dir.display(),
        payload_dir = payload_dir.display(),
        manifest = manifest.display(),
    ));
    let script_path = tmp.path().join("artifact-nounset.sh");
    fs::write(&script_path, &script).expect("write artifact script");
    let out = Command::new(bash_executable())
        .arg(&script_path)
        .output()
        .expect("run artifact nounset test");
    assert!(
        out.status.success(),
        "artifact.bash failed under set -euo pipefail:\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&manifest).expect("read manifest"))
            .expect("valid manifest json");
    assert_eq!(parsed["matched_source_paths"], serde_json::json!([]));
    assert_eq!(parsed["copied_relative_paths"], serde_json::json!([]));
}

#[test]
fn at_launch_prefers_manifest_digest_and_rejects_untrusted_digest_cache_sidecars() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let img = tmp.path().join("app.sqsh");
    fs::write(&img, b"original-verified-image").expect("write original sqsh");
    let original_sha = crate::cache::sha256_artifact_file(&img).expect("original sha");

    let mut plan = signal_plan(SlurmConfig::default());
    plan.ordered_services[0].runtime_image = img.clone();
    plan.runtime.verify = Some(crate::spec::RuntimeVerifyConfig {
        policy: crate::trust::ContainerTrustPolicy::BlessedBase,
        at_launch: true,
        ..crate::spec::RuntimeVerifyConfig::default()
    });

    // 1. When `<image>.json` records `content_digest`, render must pin that
    // expected digest (supporting both bare 64-hex and `sha256:`-prefixed
    // values) even if the image file on disk was tampered after `prepare`.
    let manifest_path = crate::cache::manifest_path_for(&img);
    fs::write(
        &manifest_path,
        serde_json::json!({ "content_digest": format!("sha256:{original_sha}") }).to_string(),
    )
    .expect("write manifest");
    fs::write(&img, b"tampered-image-bytes").expect("tamper image");
    let tampered_sha = crate::cache::sha256_artifact_file(&img).expect("tampered sha");
    assert_ne!(tampered_sha, original_sha);

    let guarded = render_script(&plan).expect("render with manifest digest");
    assert!(
        guarded.contains(&original_sha) && !guarded.contains(&tampered_sha),
        "at_launch must prefer sidecar manifest content_digest over tampered disk bytes"
    );

    // Also verify bare 64-hex manifest content_digest (without `sha256:` prefix).
    fs::write(
        &manifest_path,
        serde_json::json!({ "content_digest": original_sha }).to_string(),
    )
    .expect("write bare manifest");
    let guarded_bare = render_script(&plan).expect("render with bare manifest digest");
    assert!(guarded_bare.contains(&original_sha) && !guarded_bare.contains(&tampered_sha));

    // Remove the manifest so subsequent checks exercise `.sha256-cache` validation.
    fs::remove_file(&manifest_path).expect("remove manifest");
    let meta = fs::metadata(&img).expect("stat sqsh");
    let modified = meta
        .modified()
        .expect("mtime")
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix mtime");
    let canonical = fs::canonicalize(&img).unwrap_or_else(|_| img.clone());
    let cache_path = crate::tracked_paths::artifact_digest_cache_path(&img);
    let sentinel = "b".repeat(64);
    assert_ne!(sentinel, tampered_sha);

    // 2. Oversized (> 4096 bytes) digest cache sidecar must be rejected.
    let mut oversized = serde_json::json!({
        "path": canonical.display().to_string(),
        "size_bytes": meta.len(),
        "mtime_secs": modified.as_secs(),
        "mtime_nanos": modified.subsec_nanos(),
        "sha256": sentinel,
        "padding": "x".repeat(5000),
    });
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        oversized["dev"] = serde_json::json!(meta.dev());
        oversized["ino"] = serde_json::json!(meta.ino());
        oversized["ctime_secs"] = serde_json::json!(meta.ctime());
        oversized["ctime_nanos"] = serde_json::json!(meta.ctime_nsec());
    }
    fs::write(&cache_path, oversized.to_string()).expect("write oversized cache");
    let oversized_render = render_script(&plan).expect("render oversized cache");
    assert!(
        oversized_render.contains(&tampered_sha) && !oversized_render.contains(&sentinel),
        "oversized .sha256-cache must be ignored and re-hashed from disk"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, symlink};

        // 3. Legacy cache missing Unix dev/ino/ctime fields must be rejected.
        fs::write(
            &cache_path,
            serde_json::json!({
                "path": canonical.display().to_string(),
                "size_bytes": meta.len(),
                "mtime_secs": modified.as_secs(),
                "mtime_nanos": modified.subsec_nanos(),
                "sha256": sentinel,
            })
            .to_string(),
        )
        .expect("write cache missing unix metadata");
        let legacy_render = render_script(&plan).expect("render legacy cache");
        assert!(
            legacy_render.contains(&tampered_sha) && !legacy_render.contains(&sentinel),
            "cache without Unix dev/ino/ctime must be treated as miss"
        );

        // 4. Mismatched inode (swapped file) must be rejected.
        fs::write(
            &cache_path,
            serde_json::json!({
                "path": canonical.display().to_string(),
                "size_bytes": meta.len(),
                "mtime_secs": modified.as_secs(),
                "mtime_nanos": modified.subsec_nanos(),
                "dev": meta.dev(),
                "ino": meta.ino().wrapping_add(1),
                "ctime_secs": meta.ctime(),
                "ctime_nanos": meta.ctime_nsec(),
                "sha256": sentinel,
            })
            .to_string(),
        )
        .expect("write cache with wrong ino");
        let wrong_ino_render = render_script(&plan).expect("render wrong ino");
        assert!(
            wrong_ino_render.contains(&tampered_sha) && !wrong_ino_render.contains(&sentinel),
            "cache with mismatched inode must be rejected"
        );

        // 5. Symlinked `.sha256-cache` must be rejected.
        let target_cache = tmp.path().join("real-cache.json");
        fs::write(
            &target_cache,
            serde_json::json!({
                "path": canonical.display().to_string(),
                "size_bytes": meta.len(),
                "mtime_secs": modified.as_secs(),
                "mtime_nanos": modified.subsec_nanos(),
                "dev": meta.dev(),
                "ino": meta.ino(),
                "ctime_secs": meta.ctime(),
                "ctime_nanos": meta.ctime_nsec(),
                "sha256": sentinel,
            })
            .to_string(),
        )
        .expect("write target cache");
        fs::remove_file(&cache_path).expect("remove regular cache");
        symlink(&target_cache, &cache_path).expect("symlink cache");
        let symlink_render = render_script(&plan).expect("render symlink cache");
        assert!(
            symlink_render.contains(&tampered_sha) && !symlink_render.contains(&sentinel),
            "symlinked .sha256-cache must be rejected"
        );
    }
}
