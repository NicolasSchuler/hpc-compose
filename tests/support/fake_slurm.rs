use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use hpc_compose::render::log_file_name_for_service;

use super::cli_runner::{shell_quote, test_bash_path, write_script};

pub(crate) fn write_fake_srun(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
exit 0
"#,
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn write_fake_srun_failure_policy(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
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
state_root="${SLURM_SUBMIT_DIR:-$PWD}/.hpc-compose/fake-srun"
mkdir -p "$state_root"
key="$(printf '%s' "$job_name" | tr -c 'A-Za-z0-9._-' '_')"
count_file="$state_root/${key}.count"
plan_file="$state_root/${key}.plan"
count=0
if [[ -f "$count_file" ]]; then
  count="$(cat "$count_file")"
fi
count=$((count + 1))
echo "$count" > "$count_file"
if [[ -f "$plan_file" ]]; then
  line="$(sed -n "${count}p" "$plan_file")"
  if [[ -z "$line" ]]; then
    line="$(tail -n 1 "$plan_file")"
  fi
  if [[ -n "$line" ]]; then
    read -r exit_code sleep_seconds <<< "$line"
    sleep_seconds="${sleep_seconds:-0}"
    if (( sleep_seconds > 0 )); then
      sleep "$sleep_seconds"
    fi
    exit "$exit_code"
  fi
fi
case "$job_name" in
  hpc-compose:app)
    if (( count == 1 )); then
      exit 41
    fi
    exit 0
    ;;
  hpc-compose:sidecar)
    exit 42
    ;;
  hpc-compose:flaky)
    exit 43
    ;;
  *)
    exit 0
    ;;
esac
"#,
    );
    write_fake_scontrol(tmpdir);
    path
}

fn fake_srun_key(job_name: &str) -> String {
    job_name
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

pub(crate) fn write_fake_srun_failure_policy_plan(
    tmpdir: &Path,
    job_name: &str,
    attempts: &[(i32, u64)],
) -> PathBuf {
    let path = write_fake_srun_failure_policy(tmpdir);
    let state_root = tmpdir.join(".hpc-compose/fake-srun");
    fs::create_dir_all(&state_root).expect("create fake srun state");
    let key = fake_srun_key(job_name);
    let plan = attempts
        .iter()
        .map(|(exit_code, sleep_seconds)| format!("{exit_code} {sleep_seconds}"))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(state_root.join(format!("{key}.plan")), format!("{plan}\n")).expect("write plan");
    path
}

pub(crate) fn write_fake_srun_failure(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
exit 17
"#,
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn write_fake_srun_capture(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let path = tmpdir.join("srun");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
if [[ "${{1:-}}" == "--help" ]]; then
  echo "usage: srun --container-image=IMAGE"
  exit 0
fi
output_path=""
for arg in "$@"; do
  case "$arg" in
    --output=*)
      output_path="${{arg#--output=}}"
      ;;
  esac
done
printf 'args:%s\n' "$*" >> '{}'
printf 'env:%s|%s|%s|%s\n' "${{HPC_COMPOSE_PRIMARY_NODE:-}}" "${{HPC_COMPOSE_NODE_COUNT:-}}" "${{HPC_COMPOSE_NODELIST:-}}" "${{HPC_COMPOSE_NODELIST_FILE:-}}" >> '{}'
printf 'service_env:%s|%s|%s|%s\n' "${{HPC_COMPOSE_SERVICE_PRIMARY_NODE:-}}" "${{HPC_COMPOSE_SERVICE_NODE_COUNT:-}}" "${{HPC_COMPOSE_SERVICE_NODELIST:-}}" "${{HPC_COMPOSE_SERVICE_NODELIST_FILE:-}}" >> '{}'
printf 'dist_env:%s|%s|%s|%s|%s\n' "${{HPC_COMPOSE_DIST_MASTER_ADDR:-}}" "${{HPC_COMPOSE_DIST_MASTER_PORT:-}}" "${{HPC_COMPOSE_DIST_NNODES:-}}" "${{HPC_COMPOSE_DIST_NPROC_PER_NODE:-}}" "${{HPC_COMPOSE_DIST_WORLD_SIZE:-}}" >> '{}'
printf 'mpi_env:%s|%s\n' "${{HPC_COMPOSE_MPI_HOSTFILE:-}}" "${{HPC_COMPOSE_MPI_TYPE:-}}" >> '{}'
if [[ -n "$output_path" ]]; then
  mkdir -p "$(dirname "$output_path")"
  printf 'ready\n' >> "$output_path"
fi
if [[ "$*" == *"--job-name=hpc-compose:bootstrap"* ]]; then
  sleep 2
fi
exit 0
"#,
            log_path.display(),
            log_path.display(),
            log_path.display(),
            log_path.display(),
            log_path.display()
        ),
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn write_fake_scontrol(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("scontrol");
    write_script(
        &path,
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
    path
}

/// Fake `salloc` that records its full argv (one line per invocation) to
/// `log_path`, then emulates `salloc [opts] command...`: it shifts past the
/// leading `--flag[=value]` options the CLI passes, exports a synthetic
/// `SLURM_JOB_ID` (plus nodelist / node count / submit dir so the allocation
/// bootstrap script can populate `HPC_COMPOSE_*`), and `exec`s the remaining
/// command so the inner program actually runs under the allocation.
///
/// When `exit_override` is `Some(code)` the fake records its argv and then
/// exits with `code` *without* running the inner command, simulating salloc
/// itself failing so callers can assert exit-code propagation. The paired
/// `scontrol` fake is written alongside because the bootstrap resolves node
/// names through it.
pub(crate) fn write_fake_salloc(
    tmpdir: &Path,
    log_path: &Path,
    exit_override: Option<i32>,
) -> PathBuf {
    let path = tmpdir.join("salloc");
    let exit_line = match exit_override {
        Some(code) => format!("exit {code}\n"),
        None => String::new(),
    };
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{log}'
{exit_line}while [[ $# -gt 0 && "$1" == --* ]]; do
  shift
done
export SLURM_JOB_ID=4242
export SLURM_JOB_NODELIST='node01'
export SLURM_JOB_NUM_NODES=1
export SLURM_SUBMIT_DIR="$PWD"
exec "$@"
"#,
            log = log_path.display(),
            exit_line = exit_line,
        ),
    );
    write_fake_scontrol(tmpdir);
    path
}

pub(crate) fn write_fake_sbatch(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
echo "Submitted batch job 12345"
"#,
    );
    path
}

pub(crate) fn write_fake_sbatch_with_log(tmpdir: &Path, log_path: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-log");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
echo "Submitted batch job 12345"
"#,
            log_path.display()
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-run-script");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path" >/dev/null 2>&1
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_parsable_runs_script(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-parsable-run-script");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --parsable)
      shift
      ;;
    --*)
      shift
      ;;
    *)
      script_path="$1"
      shift
      ;;
  esac
done
if [[ -z "$script_path" ]]; then
  echo "missing script path" >&2
  exit 2
fi
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path" >/dev/null 2>&1 &
echo "12345;test-cluster"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script_with_job_output(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-run-script-with-output");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path"
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script_ignoring_job_exit(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sbatch-run-script-ignore-exit");
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST=node01
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path" >/dev/null 2>&1 || true
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_sbatch_runs_script_with_nodelist(
    tmpdir: &Path,
    file_name: &str,
    job_nodelist: &str,
) -> PathBuf {
    let path = tmpdir.join(file_name);
    let bash = shell_quote(&test_bash_path().display().to_string());
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script_path="${{1:?missing script path}}"
PATH="{}:$PATH"
export SLURM_JOB_ID=12345
export SLURM_JOB_NODELIST='{}'
export SLURM_SUBMIT_DIR="$PWD"
{} "$script_path"
echo "Submitted batch job 12345"
"#,
            tmpdir.display(),
            job_nodelist,
            bash
        ),
    );
    path
}

pub(crate) fn write_fake_scancel(tmpdir: &Path, log_path: &Path, success: bool) -> PathBuf {
    let path = tmpdir.join(if success { "scancel" } else { "scancel-fail" });
    let body = if success {
        format!(
            "#!/bin/bash\nset -euo pipefail\necho \"$@\" >> '{}'\n",
            log_path.display()
        )
    } else {
        format!(
            "#!/bin/bash\nset -euo pipefail\necho \"$@\" >> '{}'\necho 'permission denied' >&2\nexit 17\n",
            log_path.display()
        )
    };
    write_script(&path, &body);
    path
}

pub(crate) fn write_fake_squeue(tmpdir: &Path, state_file: &Path) -> PathBuf {
    let path = tmpdir.join("squeue");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
content="$(cat '{}' 2>/dev/null || true)"
format_string=""
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "-o" || "$prev" == "--format" ]]; then
    format_string="$arg"
  fi
  if [[ "$prev" == "-j" || "$prev" == "--jobs" ]]; then
    job="$arg"
  fi
  case "$arg" in
    --format=*)
      format_string="${{arg#--format=}}"
      ;;
  esac
  prev="$arg"
done
state=""
reason="N/A"
start="N/A"
case "$content" in
  ""|NONE)
    exit 0
    ;;
  *"STATE="*)
    while IFS= read -r line; do
      case "$line" in
        STATE=*)
          state="${{line#STATE=}}"
          ;;
        REASON=*)
          reason="${{line#REASON=}}"
          ;;
        START=*)
          start="${{line#START=}}"
          ;;
      esac
    done <<< "$content"
    ;;
  *)
    while IFS= read -r line; do
      if [[ -n "$line" && "$line" != "NONE" ]]; then
        state="$line"
        break
      fi
    done <<< "$content"
    ;;
esac
if [[ -z "$state" || "$state" == "NONE" ]]; then
  exit 0
fi
case "$format_string" in
  *"%i|%T|%r|%S"*)
    # Batched probe: one row per requested id, keyed by job id.
    IFS=',' read -ra ids <<< "$job"
    for id in "${{ids[@]}}"; do
      printf '%s|%s|%s|%s\n' "$id" "$state" "${{reason:-N/A}}" "${{start:-N/A}}"
    done
    ;;
  *"%T|%r|%S"*)
    printf '%s|%s|%s\n' "$state" "${{reason:-N/A}}" "${{start:-N/A}}"
    ;;
  *)
    printf '%s\n' "$state"
    ;;
esac
"#,
            state_file.display()
        ),
    );
    path
}

pub(crate) fn write_fake_squeue_with_argv_log(
    tmpdir: &Path,
    state_file: &Path,
    log_path: &Path,
) -> PathBuf {
    let path = tmpdir.join("squeue-log");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
exec '{}' "$@"
"#,
            log_path.display(),
            write_fake_squeue(tmpdir, state_file).display()
        ),
    );
    path
}

pub(crate) fn write_fake_sacct(tmpdir: &Path, state_file: &Path) -> PathBuf {
    let path = tmpdir.join("sacct");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
content="$(cat '{}' 2>/dev/null || true)"
format_string=""
job=""
prev=""
for arg in "$@"; do
  if [[ "$prev" == "--format" ]]; then
    format_string="$arg"
  fi
  if [[ "$prev" == "-j" || "$prev" == "--jobs" ]]; then
    job="$arg"
  fi
  case "$arg" in
    --format=*)
      format_string="${{arg#--format=}}"
      ;;
  esac
  prev="$arg"
done
state=""
reason="None"
eligible="Unknown"
start="Unknown"
case "$content" in
  ""|NONE)
    exit 0
    ;;
  *"STATE="*)
    while IFS= read -r line; do
      case "$line" in
        STATE=*)
          state="${{line#STATE=}}"
          ;;
        REASON=*)
          reason="${{line#REASON=}}"
          ;;
        ELIGIBLE=*)
          eligible="${{line#ELIGIBLE=}}"
          ;;
        START=*)
          start="${{line#START=}}"
          ;;
      esac
    done <<< "$content"
    ;;
  *)
    while IFS= read -r line; do
      if [[ -n "$line" && "$line" != "NONE" ]]; then
        state="$line"
        break
      fi
    done <<< "$content"
    ;;
esac
if [[ -z "$state" || "$state" == "NONE" ]]; then
  exit 0
fi
case "$format_string" in
  *"JobID,State,Eligible,Start,Reason"*)
    # Batched probe: one row per requested id, keyed by job id.
    IFS=',' read -ra ids <<< "$job"
    for id in "${{ids[@]}}"; do
      printf '%s|%s|%s|%s|%s\n' \
        "$id" \
        "$state" \
        "${{eligible:-Unknown}}" \
        "${{start:-Unknown}}" \
        "${{reason:-None}}"
    done
    ;;
  *"State,Eligible,Start,Reason"*)
    printf '%s|%s|%s|%s\n' \
      "$state" \
      "${{eligible:-Unknown}}" \
      "${{start:-Unknown}}" \
      "${{reason:-None}}"
    ;;
  *)
    printf '%s\n' "$state"
    ;;
esac
"#,
            state_file.display()
        ),
    );
    path
}

pub(crate) fn write_fake_sacct_with_argv_log(
    tmpdir: &Path,
    state_file: &Path,
    log_path: &Path,
) -> PathBuf {
    let path = tmpdir.join("sacct-log");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
printf '%s\n' "$*" >> '{}'
exec '{}' "$@"
"#,
            log_path.display(),
            write_fake_sacct(tmpdir, state_file).display()
        ),
    );
    path
}

pub(crate) fn write_fake_sacct_accounting(
    tmpdir: &Path,
    state_file: &Path,
    accounting_file: &Path,
) -> PathBuf {
    let path = tmpdir.join("sacct-accounting");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
format_string=""
for arg in "$@"; do
  case "$arg" in
    --format=*)
      format_string="${{arg#--format=}}"
      ;;
  esac
done
if [[ "$format_string" == *"JobIDRaw,JobName,State"* ]]; then
  cat '{}' 2>/dev/null || true
  exit 0
fi
exec '{}' "$@"
"#,
            accounting_file.display(),
            write_fake_sacct(tmpdir, state_file).display()
        ),
    );
    path
}

pub(crate) fn write_fake_sacct_failure(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sacct-fail");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
echo "accounting database unavailable" >&2
exit 42
"#,
    );
    path
}

pub(crate) fn write_fake_sstat(tmpdir: &Path, output_file: &Path) -> PathBuf {
    let path = tmpdir.join("sstat");
    write_script(
        &path,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
cat '{}' 2>/dev/null || true
"#,
            output_file.display()
        ),
    );
    path
}

pub(crate) fn write_fake_sstat_failure(tmpdir: &Path) -> PathBuf {
    let path = tmpdir.join("sstat-fail");
    write_script(
        &path,
        r#"#!/bin/bash
set -euo pipefail
echo "job accounting unavailable" >&2
exit 23
"#,
    );
    path
}

struct FakeWatchSbatchOptions<'a> {
    tmpdir: &'a Path,
    job_id: &'a str,
    squeue_state: &'a Path,
    sacct_state: &'a Path,
    terminal_state: &'a str,
    final_log_line: &'a str,
    pending_delay: &'a str,
    running_delay: &'a str,
    gap_delay: &'a str,
}

pub(crate) fn write_fake_watch_sbatch(
    tmpdir: &Path,
    job_id: &str,
    squeue_state: &Path,
    sacct_state: &Path,
    terminal_state: &str,
    final_log_line: &str,
    include_sacct_gap: bool,
) -> PathBuf {
    let gap_delay = if include_sacct_gap { "0.06" } else { "0" };
    write_fake_watch_sbatch_with_options(&FakeWatchSbatchOptions {
        tmpdir,
        job_id,
        squeue_state,
        sacct_state,
        terminal_state,
        final_log_line,
        pending_delay: "0.06",
        running_delay: "0.06",
        gap_delay,
    })
}

fn write_fake_watch_sbatch_with_options(opts: &FakeWatchSbatchOptions<'_>) -> PathBuf {
    let path = opts.tmpdir.join(format!(
        "sbatch-{}-{}",
        opts.terminal_state.to_lowercase(),
        opts.job_id
    ));
    let log_dir = opts
        .tmpdir
        .join(format!(".hpc-compose/{}/logs", opts.job_id));
    let service_log = log_dir.join(log_file_name_for_service("app"));
    write_script(
        &path,
        &format!(
            r#"#!/bin/sh
set -eu
mkdir -p '{}'
printf 'PENDING\n' > '{}'
rm -f '{}'
(
  sleep {}
  printf 'RUNNING\n' > '{}'
  printf 'booting\n' > '{}'
  sleep {}
  printf '{}\n' >> '{}'
  printf 'NONE\n' > '{}'
  sleep {}
  printf '{}\n' > '{}'
) >/dev/null 2>&1 &
echo "Submitted batch job {}"
"#,
            log_dir.display(),
            opts.squeue_state.display(),
            opts.sacct_state.display(),
            opts.pending_delay,
            opts.squeue_state.display(),
            service_log.display(),
            opts.running_delay,
            opts.final_log_line,
            service_log.display(),
            opts.squeue_state.display(),
            opts.gap_delay,
            opts.terminal_state,
            opts.sacct_state.display(),
            opts.job_id,
        ),
    );
    path
}

/// Scripted `sbatch` outcome for [`FakeSlurmCluster`].
#[derive(Debug, Clone)]
enum FakeSbatchResponse {
    /// Acknowledge submission and return `job_id`.
    Accept { job_id: String },
    /// Reject submission with `exit_code` and `stderr` (e.g. invalid account/partition).
    Reject { exit_code: i32, stderr: String },
}

/// Deterministic file mutation executed when a scripted `squeue` poll runs.
#[derive(Debug, Clone)]
struct StepFileWrite {
    path: PathBuf,
    content: String,
    append: bool,
}

/// One scripted `squeue` poll response for a single job id in [`FakeSlurmCluster`].
#[derive(Debug, Clone)]
pub(crate) struct FakeSqueueStep {
    /// Slurm state token (e.g. `"RUNNING"`, `"SUSPENDED"`, `"PREEMPTED"`), or
    /// `None` when the job is no longer listed in `squeue`.
    pub(crate) state: Option<String>,
    pub(crate) reason: String,
    pub(crate) start: String,
    pub(crate) exit_code: i32,
    pub(crate) stderr: Option<String>,
    file_writes: Vec<StepFileWrite>,
}

impl FakeSqueueStep {
    pub(crate) fn state(state: impl Into<String>) -> Self {
        Self {
            state: Some(state.into()),
            reason: "None".to_string(),
            start: "2026-12-20T12:00:00".to_string(),
            exit_code: 0,
            stderr: None,
            file_writes: Vec::new(),
        }
    }

    pub(crate) fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = reason.into();
        self
    }

    pub(crate) fn absent() -> Self {
        Self {
            state: None,
            reason: "None".to_string(),
            start: "N/A".to_string(),
            exit_code: 0,
            stderr: None,
            file_writes: Vec::new(),
        }
    }

    pub(crate) fn error(exit_code: i32, stderr: impl Into<String>) -> Self {
        Self {
            state: None,
            reason: "None".to_string(),
            start: "N/A".to_string(),
            exit_code,
            stderr: Some(stderr.into()),
            file_writes: Vec::new(),
        }
    }

    /// Overwrites `path` with `content` when this poll step executes.
    pub(crate) fn write_file(
        mut self,
        path: impl Into<PathBuf>,
        content: impl Into<String>,
    ) -> Self {
        self.file_writes.push(StepFileWrite {
            path: path.into(),
            content: content.into(),
            append: false,
        });
        self
    }

    /// Appends `content` to `path` when this poll step executes.
    pub(crate) fn append_file(
        mut self,
        path: impl Into<PathBuf>,
        content: impl Into<String>,
    ) -> Self {
        self.file_writes.push(StepFileWrite {
            path: path.into(),
            content: content.into(),
            append: true,
        });
        self
    }
}

/// One scripted `sacct` poll response for a single job id in [`FakeSlurmCluster`].
#[derive(Debug, Clone)]
pub(crate) struct FakeSacctStep {
    /// Slurm state token (e.g. `"COMPLETED"`, `"CANCELLED by 1000"`), or `None`
    /// when accounting has no row yet.
    pub(crate) state: Option<String>,
    pub(crate) eligible: String,
    pub(crate) start: String,
    pub(crate) reason: String,
    pub(crate) accounting_rows: Option<String>,
    pub(crate) exit_code: i32,
    pub(crate) stderr: Option<String>,
}

impl FakeSacctStep {
    pub(crate) fn state(state: impl Into<String>) -> Self {
        Self {
            state: Some(state.into()),
            eligible: "2026-12-20T11:59:55".to_string(),
            start: "2026-12-20T12:00:00".to_string(),
            reason: "None".to_string(),
            accounting_rows: None,
            exit_code: 0,
            stderr: None,
        }
    }

    pub(crate) fn empty() -> Self {
        Self {
            state: None,
            eligible: "Unknown".to_string(),
            start: "Unknown".to_string(),
            reason: "None".to_string(),
            accounting_rows: None,
            exit_code: 0,
            stderr: None,
        }
    }

    pub(crate) fn error(exit_code: i32, stderr: impl Into<String>) -> Self {
        Self {
            state: None,
            eligible: "Unknown".to_string(),
            start: "Unknown".to_string(),
            reason: "None".to_string(),
            accounting_rows: None,
            exit_code,
            stderr: Some(stderr.into()),
        }
    }
}

/// Deterministic `PENDING -> RUNNING -> terminal` watch lifecycle timeline for
/// [`FakeSlurmClusterBuilder::watch_job_lifecycle`].
pub(crate) struct WatchLifecycleSpec<'a> {
    pub(crate) project_root: &'a Path,
    pub(crate) job_id: &'a str,
    pub(crate) terminal_state: &'a str,
    pub(crate) final_log_line: &'a str,
    pub(crate) include_sacct_gap: bool,
}

/// Builder for a scripted [`FakeSlurmCluster`].
pub(crate) struct FakeSlurmClusterBuilder {
    root: PathBuf,
    sbatch: Vec<FakeSbatchResponse>,
    squeue: BTreeMap<String, Vec<FakeSqueueStep>>,
    sacct: BTreeMap<String, Vec<FakeSacctStep>>,
    scancel_failure: Option<(i32, String)>,
}

impl FakeSlurmClusterBuilder {
    pub(crate) fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
            sbatch: Vec::new(),
            squeue: BTreeMap::new(),
            sacct: BTreeMap::new(),
            scancel_failure: None,
        }
    }

    pub(crate) fn sbatch_accept(mut self, job_id: impl Into<String>) -> Self {
        self.sbatch.push(FakeSbatchResponse::Accept {
            job_id: job_id.into(),
        });
        self
    }

    pub(crate) fn sbatch_reject(mut self, exit_code: i32, stderr: impl Into<String>) -> Self {
        self.sbatch.push(FakeSbatchResponse::Reject {
            exit_code,
            stderr: stderr.into(),
        });
        self
    }

    pub(crate) fn job_squeue_timeline(
        mut self,
        job_id: impl Into<String>,
        steps: Vec<FakeSqueueStep>,
    ) -> Self {
        self.squeue.insert(job_id.into(), steps);
        self
    }

    pub(crate) fn job_sacct_timeline(
        mut self,
        job_id: impl Into<String>,
        steps: Vec<FakeSacctStep>,
    ) -> Self {
        self.sacct.insert(job_id.into(), steps);
        self
    }

    /// Registers a deterministic `sbatch` acceptance plus poll-driven `squeue`
    /// and `sacct` timelines that materialize the `app` service log without
    /// detached background sleeps.
    pub(crate) fn watch_job_lifecycle(self, spec: WatchLifecycleSpec<'_>) -> Self {
        let service_log = spec
            .project_root
            .join(format!(".hpc-compose/{}/logs", spec.job_id))
            .join(log_file_name_for_service("app"));
        let mut sacct_steps = Vec::new();
        if spec.include_sacct_gap {
            sacct_steps.push(FakeSacctStep::empty());
        }
        sacct_steps.push(FakeSacctStep::state(spec.terminal_state));

        self.sbatch_accept(spec.job_id)
            .job_squeue_timeline(
                spec.job_id,
                vec![
                    FakeSqueueStep::state("PENDING"),
                    FakeSqueueStep::state("RUNNING").write_file(&service_log, "booting\n"),
                    FakeSqueueStep::absent()
                        .append_file(&service_log, format!("{}\n", spec.final_log_line)),
                ],
            )
            .job_sacct_timeline(spec.job_id, sacct_steps)
    }

    pub(crate) fn scancel_fail(mut self, exit_code: i32, stderr: impl Into<String>) -> Self {
        self.scancel_failure = Some((exit_code, stderr.into()));
        self
    }

    pub(crate) fn build(self) -> FakeSlurmCluster {
        let cluster_dir = self.root.join("fake-slurm-cluster");
        let bin_dir = cluster_dir.join("bin");
        fs::create_dir_all(&bin_dir).expect("create fake slurm bin dir");

        let sbatch_json: Vec<serde_json::Value> = if self.sbatch.is_empty() {
            vec![serde_json::json!({"kind": "accept", "job_id": "12345"})]
        } else {
            self.sbatch
                .iter()
                .map(|resp| match resp {
                    FakeSbatchResponse::Accept { job_id } => {
                        serde_json::json!({"kind": "accept", "job_id": job_id})
                    }
                    FakeSbatchResponse::Reject { exit_code, stderr } => serde_json::json!({
                        "kind": "reject",
                        "exit_code": exit_code,
                        "stderr": stderr,
                    }),
                })
                .collect()
        };

        let squeue_json: serde_json::Map<String, serde_json::Value> = self
            .squeue
            .into_iter()
            .map(|(job_id, steps)| {
                let items: Vec<serde_json::Value> = steps
                    .into_iter()
                    .map(|step| {
                        let writes: Vec<serde_json::Value> = step
                            .file_writes
                            .into_iter()
                            .map(|write| {
                                serde_json::json!({
                                    "path": write.path.to_string_lossy(),
                                    "content": write.content,
                                    "append": write.append,
                                })
                            })
                            .collect();
                        serde_json::json!({
                            "state": step.state,
                            "reason": step.reason,
                            "start": step.start,
                            "exit_code": step.exit_code,
                            "stderr": step.stderr,
                            "file_writes": writes,
                        })
                    })
                    .collect();
                (job_id, serde_json::Value::Array(items))
            })
            .collect();

        let sacct_json: serde_json::Map<String, serde_json::Value> = self
            .sacct
            .into_iter()
            .map(|(job_id, steps)| {
                let items: Vec<serde_json::Value> = steps
                    .into_iter()
                    .map(|step| {
                        serde_json::json!({
                            "state": step.state,
                            "eligible": step.eligible,
                            "start": step.start,
                            "reason": step.reason,
                            "accounting_rows": step.accounting_rows,
                            "exit_code": step.exit_code,
                            "stderr": step.stderr,
                        })
                    })
                    .collect();
                (job_id, serde_json::Value::Array(items))
            })
            .collect();

        let scancel_json = self.scancel_failure.map(
            |(exit_code, stderr)| serde_json::json!({"exit_code": exit_code, "stderr": stderr}),
        );

        let scenario = serde_json::json!({
            "sbatch": sbatch_json,
            "squeue": squeue_json,
            "sacct": sacct_json,
            "scancel_failure": scancel_json,
        });
        let scenario_path = cluster_dir.join("scenario.json");
        fs::write(
            &scenario_path,
            serde_json::to_string_pretty(&scenario).expect("serialize scenario"),
        )
        .expect("write scenario");

        let state_path = cluster_dir.join("state.json");
        fs::write(
            &state_path,
            r#"{"sbatch_idx":0,"squeue_idx":{},"sacct_idx":{}}"#,
        )
        .expect("write state");

        let argv_log_path = cluster_dir.join("argv.jsonl");
        let driver_path = cluster_dir.join("driver.py");

        write_script(
            &driver_path,
            r#"#!/usr/bin/env python3
import fcntl
import json
from pathlib import Path
import sys

def load_step(steps, idx):
    if not steps:
        return None
    return steps[min(idx, len(steps) - 1)]

def apply_file_writes(step):
    for item in step.get("file_writes") or []:
        target = Path(item["path"])
        target.parent.mkdir(parents=True, exist_ok=True)
        mode = "a" if item.get("append") else "w"
        with target.open(mode, encoding="utf-8") as handle:
            handle.write(item["content"])

def parse_squeue_args(argv):
    fmt = ""
    jobs = []
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg in ("-o", "--format") and i + 1 < len(argv):
            fmt = argv[i + 1]
            i += 2
            continue
        if arg.startswith("--format="):
            fmt = arg.split("=", 1)[1]
        elif arg in ("-j", "--jobs") and i + 1 < len(argv):
            jobs.extend(part for part in argv[i + 1].split(",") if part)
            i += 2
            continue
        elif arg.startswith("--jobs="):
            jobs.extend(part for part in arg.split("=", 1)[1].split(",") if part)
        i += 1
    return fmt, jobs

def parse_sacct_args(argv):
    fmt = ""
    jobs = []
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == "--format" and i + 1 < len(argv):
            fmt = argv[i + 1]
            i += 2
            continue
        if arg.startswith("--format="):
            fmt = arg.split("=", 1)[1]
        elif arg in ("-j", "--jobs") and i + 1 < len(argv):
            jobs.extend(part for part in argv[i + 1].split(",") if part)
            i += 2
            continue
        elif arg.startswith("--jobs="):
            jobs.extend(part for part in arg.split("=", 1)[1].split(",") if part)
        i += 1
    return fmt, jobs

def main():
    cluster_dir = Path(sys.argv[1])
    tool = sys.argv[2]
    argv = sys.argv[3:]

    lock_path = cluster_dir / "state.lock"
    scenario = json.loads((cluster_dir / "scenario.json").read_text(encoding="utf-8"))
    state_path = cluster_dir / "state.json"
    argv_log = cluster_dir / "argv.jsonl"

    with lock_path.open("a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        with argv_log.open("a", encoding="utf-8") as log_out:
            log_out.write(json.dumps({"bin": tool, "argv": argv}) + "\n")
        state = json.loads(state_path.read_text(encoding="utf-8"))

        if tool == "sbatch":
            idx = state.get("sbatch_idx", 0)
            resp = load_step(scenario["sbatch"], idx)
            state["sbatch_idx"] = idx + 1
            state_path.write_text(json.dumps(state), encoding="utf-8")
            if resp["kind"] == "reject":
                if resp.get("stderr"):
                    print(resp["stderr"], file=sys.stderr)
                return int(resp["exit_code"])
            job_id = resp["job_id"]
            if "--parsable" in argv:
                print(f"{job_id};fake-cluster")
            else:
                print(f"Submitted batch job {job_id}")
            return 0

        if tool == "scancel":
            failure = scenario.get("scancel_failure")
            if failure is not None:
                if failure.get("stderr"):
                    print(failure["stderr"], file=sys.stderr)
                return int(failure["exit_code"])
            return 0

        if tool == "squeue":
            fmt, jobs = parse_squeue_args(argv)
            timelines = scenario.get("squeue", {})
            cursors = state.setdefault("squeue_idx", {})
            lines = []
            for jid in jobs:
                steps = timelines.get(jid)
                if not steps:
                    continue
                idx = cursors.get(jid, 0)
                step = load_step(steps, idx)
                cursors[jid] = idx + 1
                apply_file_writes(step)
                if step["exit_code"] != 0:
                    state_path.write_text(json.dumps(state), encoding="utf-8")
                    if step.get("stderr"):
                        print(step["stderr"], file=sys.stderr)
                    return int(step["exit_code"])
                st = step.get("state")
                if not st:
                    continue
                reason = step.get("reason") or "N/A"
                start = step.get("start") or "N/A"
                if "%i|%T|%r|%S" in fmt:
                    lines.append(f"{jid}|{st}|{reason}|{start}")
                elif "%T|%r|%S" in fmt:
                    lines.append(f"{st}|{reason}|{start}")
                else:
                    lines.append(st)
            state_path.write_text(json.dumps(state), encoding="utf-8")
            for line in lines:
                print(line)
            return 0

        if tool == "sacct":
            fmt, jobs = parse_sacct_args(argv)
            timelines = scenario.get("sacct", {})
            cursors = state.setdefault("sacct_idx", {})
            lines = []
            for jid in jobs:
                steps = timelines.get(jid)
                if not steps:
                    continue
                idx = cursors.get(jid, 0)
                step = load_step(steps, idx)
                cursors[jid] = idx + 1
                if step["exit_code"] != 0:
                    state_path.write_text(json.dumps(state), encoding="utf-8")
                    if step.get("stderr"):
                        print(step["stderr"], file=sys.stderr)
                    return int(step["exit_code"])
                if "JobIDRaw,JobName,State" in fmt:
                    custom = step.get("accounting_rows")
                    if custom is not None:
                        lines.extend(custom.splitlines())
                    elif step.get("state"):
                        lines.append(
                            f"{jid}|job|{step['state']}|0:0|30|1024K|00:00:10|cpu=4,mem=32G"
                        )
                    continue
                st = step.get("state")
                if not st:
                    continue
                eligible = step.get("eligible") or "Unknown"
                start = step.get("start") or "Unknown"
                reason = step.get("reason") or "None"
                if "JobID,State,Eligible,Start,Reason" in fmt:
                    lines.append(f"{jid}|{st}|{eligible}|{start}|{reason}")
                elif "State,Eligible,Start,Reason" in fmt:
                    lines.append(f"{st}|{eligible}|{start}|{reason}")
                else:
                    lines.append(st)
            state_path.write_text(json.dumps(state), encoding="utf-8")
            for line in lines:
                print(line)
            return 0

    print(f"unsupported fake slurm tool: {tool}", file=sys.stderr)
    return 2

if __name__ == "__main__":
    raise SystemExit(main())
"#,
        );

        let mut bins = BTreeMap::new();
        for tool in ["sbatch", "squeue", "sacct", "scancel"] {
            let shim = bin_dir.join(tool);
            write_script(
                &shim,
                &format!(
                    "#!/bin/bash\nset -euo pipefail\nexec python3 '{}' '{}' '{}' \"$@\"\n",
                    driver_path.display(),
                    cluster_dir.display(),
                    tool
                ),
            );
            bins.insert(tool.to_string(), shim);
        }

        FakeSlurmCluster {
            argv_log_path,
            sbatch_bin: bins.remove("sbatch").expect("sbatch shim"),
            squeue_bin: bins.remove("squeue").expect("squeue shim"),
            sacct_bin: bins.remove("sacct").expect("sacct shim"),
            scancel_bin: bins.remove("scancel").expect("scancel shim"),
        }
    }
}

/// Scripted fake Slurm cluster backed by per-job timelines and argv logs.
pub(crate) struct FakeSlurmCluster {
    argv_log_path: PathBuf,
    sbatch_bin: PathBuf,
    squeue_bin: PathBuf,
    sacct_bin: PathBuf,
    scancel_bin: PathBuf,
}

impl FakeSlurmCluster {
    pub(crate) fn builder(root: &Path) -> FakeSlurmClusterBuilder {
        FakeSlurmClusterBuilder::new(root)
    }

    pub(crate) fn sbatch_bin(&self) -> &Path {
        &self.sbatch_bin
    }

    pub(crate) fn squeue_bin(&self) -> &Path {
        &self.squeue_bin
    }

    pub(crate) fn sacct_bin(&self) -> &Path {
        &self.sacct_bin
    }

    pub(crate) fn scancel_bin(&self) -> &Path {
        &self.scancel_bin
    }

    /// Writes `.hpc-compose/settings.toml` inside `project_dir` pointing
    /// `[defaults.binaries]` at this cluster's fake binaries.
    pub(crate) fn write_settings(&self, project_dir: &Path) -> PathBuf {
        let settings_dir = project_dir.join(".hpc-compose");
        fs::create_dir_all(&settings_dir).expect("create settings dir");
        let path = settings_dir.join("settings.toml");
        fs::write(
            &path,
            format!(
                "[defaults.binaries]\nsbatch = {:?}\nsqueue = {:?}\nsacct = {:?}\nscancel = {:?}\n",
                self.sbatch_bin.display().to_string(),
                self.squeue_bin.display().to_string(),
                self.sacct_bin.display().to_string(),
                self.scancel_bin.display().to_string(),
            ),
        )
        .expect("write settings.toml");
        path
    }

    /// Returns recorded argv vectors for every invocation of `tool`
    /// (`"sbatch"`, `"squeue"`, `"sacct"`, or `"scancel"`).
    pub(crate) fn calls(&self, tool: &str) -> Vec<Vec<String>> {
        let Ok(content) = fs::read_to_string(&self.argv_log_path) else {
            return Vec::new();
        };
        content
            .lines()
            .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
            .filter(|entry| entry["bin"].as_str() == Some(tool))
            .map(|entry| {
                entry["argv"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|arg| arg.as_str().map(str::to_string))
                    .collect()
            })
            .collect()
    }
}
