use std::fs;

use crate::support::*;
use serde_json::Value;

#[test]
fn inspect_json_preflight_json_and_init_cover_new_modes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_env_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    let inspect_verbose = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--verbose",
        ],
    );
    assert_success(&inspect_verbose);
    let inspect_verbose_stdout = stdout_text(&inspect_verbose);
    assert!(inspect_verbose_stdout.contains("environment:"));
    assert!(inspect_verbose_stdout.contains("  - SECRET_TOKEN"));
    assert!(!inspect_verbose_stdout.contains("SECRET_TOKEN=super-secret"));
    assert!(inspect_verbose_stdout.contains(&format!(
        "{}:/workspace",
        tmpdir.path().join("app").display()
    )));
    assert!(inspect_verbose_stdout.contains("/hpc-compose/job"));
    assert!(inspect_verbose_stdout.contains("effective srun args:"));

    let inspect_json = run_cli(
        tmpdir.path(),
        &[
            "inspect",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&inspect_json);
    let inspect_json_stdout = stdout_text(&inspect_json);
    assert!(!inspect_json_stdout.contains("super-secret"));
    assert!(inspect_json_stdout.contains("<redacted>"));
    assert!(inspect_json_stdout.contains("hi-from-dotenv"));

    let preflight_json = run_cli(
        tmpdir.path(),
        &[
            "preflight",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&preflight_json);
    let preflight_value: Value =
        serde_json::from_str(&stdout_text(&preflight_json)).expect("preflight json");
    assert!(
        preflight_value["summary"]["passed_checks"]
            .as_u64()
            .unwrap_or(0)
            > 0
    );
    assert!(preflight_value["passed_checks"].is_array());
}

#[test]
fn help_and_template_discovery_surface_guided_workflows() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let top_help = run_cli(tmpdir.path(), &["--help"]);
    assert_success(&top_help);
    let top_help_stdout = stdout_text(&top_help);
    assert!(top_help_stdout.contains("Start here:"));
    assert!(top_help_stdout.contains("hpc-compose plan "));
    assert!(top_help_stdout.contains("hpc-compose up --dry-run "));
    assert!(top_help_stdout.contains("hpc-compose debug --preflight"));
    assert!(top_help_stdout.contains("./compose.yaml (or ./compose.yml)"));
    // `--help` lists every command under its workflow group with its own about.
    assert!(top_help_stdout.contains("Everyday: plan, submit, monitor, and stop jobs"));
    assert!(
        top_help_stdout.contains("Check setup: validate specs, lint, and verify cluster tooling")
    );
    assert!(
        top_help_stdout.contains("Results: inspect services, metrics, comparisons, and outputs")
    );
    assert!(
        top_help_stdout.contains("  plan         Validate and preview a static execution plan")
    );
    assert!(
        top_help_stdout.contains("  config       Render the fully interpolated effective config")
    );
    assert!(top_help_stdout.contains("Exit codes:"));
    assert!(top_help_stdout.contains("  2    usage error or invalid spec"));
    assert!(top_help_stdout.contains("  130  interrupted by Ctrl-C (SIGINT)"));
    assert!(top_help_stdout.contains("--color <WHEN>"));
    assert!(top_help_stdout.contains("-q, --quiet"));
    assert!(top_help_stdout.contains("-f, --file <FILE>"));
    assert!(top_help_stdout.contains("--profile <NAME>"));
    assert!(top_help_stdout.contains("--settings-file <PATH>"));
    assert!(top_help_stdout.contains("[env: HPC_COMPOSE_FILE=]"));
    assert!(!top_help_stdout.contains("submit       "));
    // The guide and command groups come before the global options, and clap's
    // flat `Commands:` list is replaced by the grouped listing.
    assert!(!top_help_stdout.contains("\nCommands:\n"));
    let groups_at = top_help_stdout.find("Everyday:").expect("groups");
    let options_at = top_help_stdout
        .find("Global options:")
        .expect("global options");
    assert!(groups_at < options_at, "{top_help_stdout}");
    assert!(top_help_stdout.contains("Use `hpc-compose help <command>` for command details."));

    // `-h` stays a short guide; `--help` carries the full listing.
    let short_help = run_cli(tmpdir.path(), &["-h"]);
    assert_success(&short_help);
    let short_help_stdout = stdout_text(&short_help);
    assert!(short_help_stdout.contains("Start here:"));
    assert!(!short_help_stdout.contains("Everyday:"));
    assert!(!short_help_stdout.contains("Exit codes:"));
    assert!(short_help_stdout.contains("Run `hpc-compose --help` for every command"));

    // A bare invocation teaches the tool instead of failing with a usage error,
    // even when an environment default counts as a supplied argument for clap.
    for env in [None, Some(("HPC_COMPOSE_FILE", "elsewhere.yaml"))] {
        let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_hpc-compose"));
        command.current_dir(tmpdir.path());
        clear_global_option_env(&mut command);
        if let Some((name, value)) = env {
            command.env(name, value);
        }
        let bare = command.output().expect("run bare hpc-compose");
        assert_success(&bare);
        assert!(stdout_text(&bare).contains("Start here:"), "{env:?}");
        assert!(
            stderr_text(&bare).is_empty(),
            "{env:?}: {}",
            stderr_text(&bare)
        );
    }

    let cache_help = run_cli(tmpdir.path(), &["cache", "--help"]);
    assert_success(&cache_help);
    let cache_help_stdout = stdout_text(&cache_help);
    assert!(cache_help_stdout.contains("cache inspect -f compose.yaml"));
    assert!(cache_help_stdout.contains("list     List cached image artifacts"));
    assert!(cache_help_stdout.contains("inspect  Inspect cache reuse for the current plan"));
    assert!(cache_help_stdout.contains("prune    Prune cached image artifacts"));

    let jobs_help = run_cli(tmpdir.path(), &["jobs", "--help"]);
    assert_success(&jobs_help);
    let jobs_help_stdout = stdout_text(&jobs_help);
    assert!(jobs_help_stdout.contains("jobs list --format json"));
    assert!(jobs_help_stdout.contains("list    List tracked jobs discovered under the repo tree"));
    assert!(
        jobs_help_stdout.contains("export  Export one or more tracked jobs into a publish-safe")
    );

    let submit_help = run_cli(tmpdir.path(), &["submit", "--help"]);
    assert_failure(&submit_help);
    assert!(stderr_text(&submit_help).contains("unrecognized subcommand 'submit'"));
    assert!(stderr_text(&submit_help).contains("'submit' is now 'hpc-compose up'"));
    let tip = |typo: &str| {
        let output = run_cli(tmpdir.path(), &[typo]);
        assert_eq!(output.status.code(), Some(2), "{typo}");
        stderr_text(&output)
            .lines()
            .find(|line| line.contains("tip:"))
            .map(str::to_string)
    };
    // The likeliest command comes first, and a far one is not suggested.
    assert!(tip("stauts").is_some_and(|tip| tip.ends_with(": 'status', 'stats'")));
    assert!(tip("tmux").is_some_and(|tip| tip.contains("logs --tmux")));
    assert_eq!(tip("weather"), None);

    let plan_help = run_cli(tmpdir.path(), &["plan", "--help"]);
    assert_success(&plan_help);
    let plan_help_stdout = stdout_text(&plan_help);
    assert!(plan_help_stdout.contains("--show-script"));
    assert!(plan_help_stdout.contains("--format <FORMAT>"));
    assert!(plan_help_stdout.contains("without touching Slurm"));

    let up_help = run_cli(tmpdir.path(), &["up", "--help"]);
    assert_success(&up_help);
    let up_help_stdout = stdout_text(&up_help);
    assert!(up_help_stdout.contains("--detach"));
    assert!(up_help_stdout.contains("--watch-queue"));
    assert!(up_help_stdout.contains("--queue-warn-after <DURATION>"));
    assert!(up_help_stdout.contains("--watch-mode <MODE>"));
    assert!(!up_help_stdout.contains("--no-tui"));
    assert!(up_help_stdout.contains("Tool overrides"));
    // The options every command shares are listed once, on the root page.
    assert!(!up_help_stdout.contains("--settings-file"));
    assert!(up_help_stdout.contains("hpc-compose --help"));
    let via_help = run_cli(tmpdir.path(), &["help", "up"]);
    assert_eq!(stdout_text(&via_help), up_help_stdout);

    let debug_help = run_cli(tmpdir.path(), &["debug", "--help"]);
    assert_success(&debug_help);
    let debug_help_stdout = stdout_text(&debug_help);
    assert!(debug_help_stdout.contains("--preflight"));
    assert!(debug_help_stdout.contains("likely cause"));

    let cli_reference = include_str!("../docs/src/cli-reference.md");
    assert!(cli_reference.contains("| `doctor cluster-report` |"));
    assert!(cli_reference.contains("hpc-compose doctor cluster-report"));
    let quickstart_demo = include_str!("../docs/src/quickstart-demo.cast");
    assert!(quickstart_demo.contains("hpc-compose plan -f examples/minimal-batch.yaml"));
    assert!(quickstart_demo.contains("hpc-compose plan --show-script"));
    assert!(!quickstart_demo.contains("hpc-compose validate"));
    assert!(!quickstart_demo.contains("up --dry-run --skip-prepare --no-preflight"));

    let preflight_help = run_cli(tmpdir.path(), &["preflight", "--help"]);
    assert_success(&preflight_help);
    assert!(stdout_text(&preflight_help).contains("Treat warnings as failures"));
}

#[test]
fn doctor_fabric_smoke_renders_json_and_strips_real_workflow() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "fabric-smoke.yaml",
        &format!(
            r#"
name: fabric-smoke
runtime:
  backend: host
slurm:
  cache_dir: "{}"
  setup:
    - echo real setup should not run
  stage_in:
    - from: /shared/real-input
      to: /scratch/input
  artifacts:
    export_dir: /shared/real-artifacts
    paths:
      - /hpc-compose/job/logs/**
services:
  trainer:
    command: echo real trainer should not run
    slurm:
      ntasks: 2
      gpus_per_node: 2
      mpi:
        type: pmix
        profile: openmpi
        expected_ranks: 2
"#,
            cache_root.path().display()
        ),
    );
    let script = tmpdir.path().join("fabric.sbatch");
    let srun = tmpdir.path().join("srun");
    write_script(
        &srun,
        r#"#!/bin/bash
if [[ "${1:-}" == "--mpi=list" ]]; then
  echo "MPI plugin types: pmix pmi2"
  exit 0
fi
exit 0
"#,
    );
    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "--format",
            "json",
            "--srun-bin",
            srun.to_str().expect("path"),
            "fabric-smoke",
            "-f",
            compose.to_str().expect("path"),
            "--script-out",
            script.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("fabric json");
    assert_eq!(payload["service"], "trainer");
    assert_eq!(payload["selected_checks"], "mpi, nccl, ucx, ofi");
    assert!(payload["checks"].as_array().expect("checks").len() >= 4);
    let rendered = fs::read_to_string(script).expect("fabric script");
    assert!(rendered.contains("hpc-compose MPI/fabric smoke"));
    assert!(rendered.contains("hpc-compose NCCL smoke"));
    assert!(rendered.contains("hpc-compose UCX/IB smoke"));
    assert!(rendered.contains("hpc-compose OFI smoke"));
    assert!(rendered.contains("--mpi=pmix"));
    assert!(!rendered.contains("real setup should not run"));
    assert!(!rendered.contains("real trainer should not run"));
    assert!(!rendered.contains("/shared/real-input"));
    assert!(!rendered.contains("/shared/real-artifacts"));
}

#[test]
fn doctor_subcommands_inherit_parent_json_format() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cluster = run_cli(
        tmpdir.path(),
        &["doctor", "--format", "json", "cluster-report", "--out", "-"],
    );
    assert_success(&cluster);
    let payload: Value = serde_json::from_str(&stdout_text(&cluster)).expect("cluster json");
    assert_eq!(payload["wrote"], false);
    assert!(payload["profile"].is_object());
    assert!(payload["diagnostics"].is_object());
}

#[test]
fn doctor_fabric_smoke_submit_records_passed_and_skipped_checks() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "fabric-smoke-host.yaml",
        &format!(
            r#"
name: fabric-smoke-host
runtime:
  backend: host
slurm:
  cache_dir: "{}"
services:
  trainer:
    command: /bin/true
    slurm:
      ntasks: 2
      gpus_per_node: 1
      mpi:
        type: pmix
        expected_ranks: 2
"#,
            cache_root.path().display()
        ),
    );
    write_fake_scontrol(tmpdir.path());
    let srun = tmpdir.path().join("srun");
    write_script(
        &srun,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun"
  exit 0
fi
if [[ "${1:-}" == "--mpi=list" ]]; then
  echo "pmix pmi2"
  exit 0
fi
output_path=""
while [[ $# -gt 0 && "${1:-}" == --* ]]; do
  case "$1" in
    --output=*) output_path="${1#--output=}" ;;
  esac
  shift
done
export SLURM_NTASKS=2
export SLURM_PROCID=0
export SLURM_LOCALID=0
export SLURM_NODEID=0
PATH="$(dirname "$0"):/usr/bin:/bin"
if [[ "${1:-}" == "/bin/sh" && "${2:-}" == "-lc" ]]; then
  set -- /bin/sh -c "${@:3}"
fi
if [[ -n "$output_path" ]]; then
  mkdir -p "$(dirname "$output_path")"
  "$@" >> "$output_path" 2>&1
else
  exec "$@"
fi
"#,
    );
    write_script(
        &tmpdir.path().join("all_reduce_perf"),
        "#!/bin/bash\necho all_reduce_perf ok\n",
    );
    let sbatch = tmpdir.path().join("sbatch");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{@: -1}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path"
echo "Submitted batch job 12345"
"#,
            tmpdir.path().display(),
            bash
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "fabric-smoke",
            "-f",
            compose.to_str().expect("path"),
            "--submit",
            "--timeout",
            "10s",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("fabric json");
    assert_eq!(payload["submitted"], true);
    let checks = payload["checks"].as_array().expect("checks");
    assert!(
        checks
            .iter()
            .any(|check| check["name"] == "mpi" && check["status"] == "passed")
    );
    assert!(
        checks
            .iter()
            .any(|check| check["name"] == "nccl" && check["status"] == "passed")
    );
    assert!(checks.iter().any(|check| check["name"] == "ucx"
        && matches!(check["status"].as_str(), Some("passed" | "skipped"))));
    let log = payload["result"]["service_log"]
        .as_str()
        .expect("service log");
    assert!(log.contains("hpc-compose MPI smoke rank=0 size=2 expected=2"));
    assert!(log.contains("all_reduce_perf ok"));
}

#[test]
fn doctor_fabric_smoke_explicit_nccl_fails_when_tool_is_missing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "fabric-smoke-fail.yaml",
        &format!(
            r#"
name: fabric-smoke-fail
runtime:
  backend: host
slurm:
  cache_dir: "{}"
services:
  trainer:
    command: /bin/true
    slurm:
      ntasks: 2
      mpi:
        type: pmix
        expected_ranks: 2
"#,
            cache_root.path().display()
        ),
    );
    write_fake_scontrol(tmpdir.path());
    let srun = tmpdir.path().join("srun");
    write_script(
        &srun,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun"
  exit 0
fi
if [[ "${1:-}" == "--mpi=list" ]]; then
  echo "pmix pmi2"
  exit 0
fi
output_path=""
while [[ $# -gt 0 && "${1:-}" == --* ]]; do
  case "$1" in
    --output=*) output_path="${1#--output=}" ;;
  esac
  shift
done
export SLURM_NTASKS=2
export SLURM_PROCID=0
PATH="$(dirname "$0"):/usr/bin:/bin"
if [[ "${1:-}" == "/bin/sh" && "${2:-}" == "-lc" ]]; then
  set -- /bin/sh -c "${@:3}"
fi
if [[ -n "$output_path" ]]; then
  mkdir -p "$(dirname "$output_path")"
  "$@" >> "$output_path" 2>&1
else
  exec "$@"
fi
"#,
    );
    let sbatch = tmpdir.path().join("sbatch");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{@: -1}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path" || job_status=$?
echo "Submitted batch job 12345"
exit "${{job_status:-1}}"
"#,
            tmpdir.path().display(),
            bash
        ),
    );
    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "fabric-smoke",
            "-f",
            compose.to_str().expect("path"),
            "--checks",
            "nccl",
            "--submit",
            "--timeout",
            "5s",
            "--format",
            "json",
        ],
    );
    assert_failure(&output);
    let stdout = stdout_text(&output);
    assert!(stdout.contains("\"name\": \"nccl\""));
    assert!(stdout.contains("\"status\": \"failed\""));
    assert!(stdout.contains("all_reduce_perf not found"));
    assert!(stderr_text(&output).contains("fabric smoke probe failed"));
}

#[test]
fn completions_command_generates_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for shell in ["bash", "zsh", "fish"] {
        let output = run_cli(tmpdir.path(), &["completions", shell]);
        assert_success(&output);
        let out = stdout_text(&output);
        assert!(
            out.contains("hpc-compose"),
            "completions for {shell} should mention hpc-compose"
        );
        assert!(out.len() > 100, "completions should be non-trivial");
    }
}

#[test]
fn doctor_mpi_smoke_renders_and_requires_explicit_submit() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "mpi-smoke.yaml",
        &format!(
            r#"
name: mpi-smoke
slurm:
  cache_dir: "{}"
  setup:
    - echo real setup should not run
  submit_args:
    - --comment=real-smoke-side-effect
  scratch:
    scope: shared
    base: /tmp/real-smoke-scratch
    mount: /scratch
  stage_in:
    - from: /shared/real-input
      to: /scratch/input
  stage_out:
    - from: /scratch/output
      to: /shared/real-output
      when: always
      mode: copy
  burst_buffer:
    directives:
      - '#BB create_persistent name=real capacity=1G'
  artifacts:
    export_dir: /shared/real-artifacts
    paths:
      - /hpc-compose/job/logs/**
  resume:
    path: /shared/real-resume
services:
  mpi:
    image: debian:bookworm-slim
    command: /bin/true
    slurm:
      ntasks: 2
      mpi:
        type: pmix_v4
        profile: openmpi
        implementation: openmpi
        expected_ranks: 2
        host_mpi:
          bind_paths:
            - /opt/site/openmpi:/opt/site/openmpi:ro
          env:
            MPI_HOME: /opt/site/openmpi
"#,
            cache_root.path().display()
        ),
    );
    let script = tmpdir.path().join("smoke.sbatch");
    let srun = tmpdir.path().join("srun");
    write_script(
        &srun,
        r#"#!/bin/bash
if [[ "${1:-}" == "--mpi=list" ]]; then
  echo "MPI plugin types: pmix pmix_v4 pmi2"
  exit 0
fi
exit 0
"#,
    );
    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "--srun-bin",
            srun.to_str().expect("path"),
            "mpi-smoke",
            "-f",
            compose.to_str().expect("path"),
            "--script-out",
            script.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    assert!(stdout.contains("MPI smoke service: mpi"));
    assert!(stdout.contains("requested MPI type: pmix_v4"));
    assert!(stdout.contains("MPI profile: openmpi"));
    assert!(stdout.contains("MPI implementation: openmpi"));
    assert!(stdout.contains("advertised MPI types: pmi2, pmix, pmix_v4"));
    assert!(stdout.contains("bind: /opt/site/openmpi:/opt/site/openmpi:ro"));
    assert!(stdout.contains("env: MPI_HOME=/opt/site/openmpi"));
    assert!(stdout.contains("rendered srun: srun"));
    assert!(stdout.contains("submit: skipped"));
    let rendered = fs::read_to_string(script).expect("smoke script");
    assert!(rendered.contains("--mpi=pmix_v4"));
    assert!(rendered.contains("hpc-compose MPI smoke"));
    assert!(rendered.contains("HPC_COMPOSE_MPI_PROFILE=openmpi"));
    assert!(rendered.contains("mpi4py allreduce smoke"));
    assert!(rendered.contains("rank_variables SLURM_PROCID="));
    assert!(rendered.contains("expected_ranks=2"));
    assert!(!rendered.contains("real setup should not run"));
    assert!(!rendered.contains("real-smoke-side-effect"));
    assert!(!rendered.contains("/tmp/real-smoke-scratch"));
    assert!(!rendered.contains("/shared/real-input"));
    assert!(!rendered.contains("/shared/real-output"));
    assert!(!rendered.contains("#BB create_persistent name=real capacity=1G"));
    assert!(!rendered.contains("/shared/real-artifacts"));
    assert!(!rendered.contains("/shared/real-resume"));
}

#[test]
fn doctor_mpi_smoke_submit_runs_fake_slurm_probe() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_compose(
        tmpdir.path(),
        "mpi-smoke-host.yaml",
        &format!(
            r#"
name: mpi-smoke-host
runtime:
  backend: host
slurm:
  cache_dir: "{}"
services:
  mpi:
    command: /bin/true
    slurm:
      ntasks: 2
      mpi:
        type: pmix
        expected_ranks: 2
"#,
            cache_root.path().display()
        ),
    );
    write_fake_scontrol(tmpdir.path());
    let srun = tmpdir.path().join("srun");
    write_script(
        &srun,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun"
  exit 0
fi
if [[ "${1:-}" == "--mpi=list" ]]; then
  echo "pmix pmi2"
  exit 0
fi
while [[ $# -gt 0 && "${1:-}" == --* ]]; do
  shift
done
export SLURM_NTASKS=2
export SLURM_PROCID=0
exec "$@"
"#,
    );
    let sbatch = tmpdir.path().join("sbatch");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{@: -1}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path"
echo "Submitted batch job 12345"
"#,
            tmpdir.path().display(),
            bash
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "doctor",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "mpi-smoke",
            "-f",
            compose.to_str().expect("path"),
            "--submit",
            "--timeout",
            "5s",
        ],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    assert!(stdout.contains("submit: passed"));
    assert!(stdout.contains("hpc-compose MPI smoke rank=0 size=2 expected=2"));
}
