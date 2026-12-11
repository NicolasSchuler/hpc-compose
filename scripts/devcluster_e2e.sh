#!/usr/bin/env bash
# End-to-end smoke for the local Slurm dev cluster (a login node and two
# compute nodes).
#
# Boots the cluster (see dev-cluster/README.md) and runs hpc-compose's REAL
# `up` -> `sbatch` -> `slurmd` -> `sacct` path against it for every spec under
# dev-cluster/specs, asserting the parts unit tests can't reach: real sbatch
# submission, the job draining to the expected terminal state via sacct, expected
# log output, and that `status`/`ps`/`stats` render where applicable. This
# directly exercises the cluster code paths the unit suite mocks out. Dedicated
# blocks cover multi-node placement, a telemetry gap, the simulated GPUs, a
# publish-safe bundle replayed offline, and the cluster's site policy.
#
#   scripts/devcluster_e2e.sh            boot (build if needed), run, assert
#   DEVCLUSTER_SKIP_BUILD=1 ...          reuse an existing image (CI prebuilds it)
#   DEVCLUSTER_E2E_DOWN=1 ...            tear the cluster down when finished
#
# NOT covered here (revalidate on a real cluster): the container-runtime layer
# (pyxis/enroot, apptainer) and GPU execution. The dev cluster runs services
# with `runtime.backend: host`, and its two GPUs are simulated: they exercise
# scheduling and the telemetry pipeline, and measure nothing.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
container="hpc-compose-devcluster"
specs_dir="$repo_root/dev-cluster/specs"
work_dir="$repo_root/.tmp/devcluster-e2e"
work_specs_dir="$work_dir/specs"

# Per-spec assertion:
#   "<spec file>|<success|failure>|<sacct state>|<exit code or nonzero>|<log substring>"
# The harness enumerates every spec under specs/ and fails loudly on any spec
# that has no entry here, so a new spec can never be silently skipped.
expectations=(
  "artifacts.yaml|success|COMPLETED|0:0|dev-cluster artifacts produced"
  "failing-service.yaml|failure|FAILED|nonzero|intentional dev-cluster failure"
  "hello.yaml|success|COMPLETED|0:0|hello from a real"
  "ignore-policy.yaml|success|COMPLETED|0:0|ignore-policy: ok service succeeded"
  "multi-node.yaml|success|COMPLETED|0:0|client: done"
  "multi-service.yaml|success|COMPLETED|0:0|client: readiness gate + request succeeded"
  "pipeline-dag.yaml|success|COMPLETED|0:0|pipeline-dag: postprocess done"
  "restart-policy.yaml|success|COMPLETED|0:0|restart-policy: completed after transient failures"
  "simulated-gpu.yaml|success|COMPLETED|0:0|trainer: done"
)

# Prints the full expectation registered for a spec filename, or fails.
expectation_for() {
  local name="$1" entry
  for entry in "${expectations[@]}"; do
    if [[ "${entry%%|*}" == "$name" ]]; then
      printf '%s' "$entry"
      return 0
    fi
  done
  return 1
}

expectation_field() {
  local entry="$1" field="$2"
  local _spec_name outcome state exitcode log_substring
  IFS='|' read -r _spec_name outcome state exitcode log_substring <<< "$entry"
  case "$field" in
    outcome) printf '%s' "$outcome" ;;
    state) printf '%s' "$state" ;;
    exitcode) printf '%s' "$exitcode" ;;
    log) printf '%s' "$log_substring" ;;
    *) fail "unknown expectation field '$field'" ;;
  esac
}

red='\033[31m'; green='\033[32m'; bold='\033[1m'; reset='\033[0m'
note() { printf '%b==>%b %s\n' "$bold" "$reset" "$*"; }
pass() { printf '  %bok%b   %s\n' "$green" "$reset" "$*"; }
fail() { printf '  %bFAIL%b %s\n' "$red" "$reset" "$*" >&2; exit 1; }

# Pick the same engine the lifecycle wrapper would.
# shellcheck source=scripts/devcluster_engine.sh
source "$repo_root/scripts/devcluster_engine.sh"
devcluster_detect_engine || fail "no container engine with compose support"
engine="$DEVCLUSTER_ENGINE"

# inctr_root CMD...: run at /workspace (used before work_dir exists and in finish()).
inctr_root() { "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" "$container" "$@"; }
# inctr CMD...: run inside the owned gitignored work dir so job runtime roots
# (<submit_dir>/.hpc-compose/<jobid>) never pollute the repo root's `.hpc-compose/`.
inctr() { "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" --workdir /workspace/.tmp/devcluster-e2e "$container" "$@"; }
inctr_i() { "$engine" exec -i "${DEVCLUSTER_USER_EXEC[@]}" --workdir /workspace/.tmp/devcluster-e2e "$container" "$@"; }
# asroot CMD...: administer the cluster from the login node (reservations).
asroot() { "$engine" exec --user root "$container" "$@"; }
# onnode NODE CMD...: administer compute node NODE as root.
onnode() {
  local node="$1"
  shift
  "$engine" exec --user root "$container-$node" "$@"
}
# Resolve a tracked job's runtime root dynamically from `status --format json`
# (`log_dir` is `<job-root>/logs`), avoiding hard-coded repo runtime paths.
tracked_job_root() {
  local rel="$1" jobid="$2" status_json
  status_json="$(inctr hpc-compose status -f "$rel" --job-id "$jobid" --format json 2>/dev/null)" \
    || return 1
  python3 - "$status_json" <<'PY'
import json, pathlib, sys
data = json.loads(sys.argv[1])
log_dir = data.get("log_dir") or ""
if not log_dir:
    sys.exit(1)
print(pathlib.Path(log_dir).parent)
PY
}

# Job ids submitted with --detach by the dedicated blocks below. The EXIT trap
# scancels any still around so a mid-run failure can't leave the nodes busy
# (a leaked `sleep 300` would otherwise time out every later run at the idle gate).
detached_jobids=()
reservation_created=0
short_max_time_changed=0
# Job ids captured from the generic loop for post-loop deep-checks: artifacts
# (pull/artifacts), multi-service (complete_on/host.json/metrics/summary), and
# hello (read-side reader pack).
artifacts_jobid=""
multi_jobid=""
hello_jobid=""

# Submit SPEC ($1) with `up --detach`, assert a real sbatch submission, register
# the job for trap-cleanup, and set $DETACHED_JOBID to the parsed id. MUST run in
# the current shell (never `$(detach_submit ...)`): a subshell would make `fail`
# abort only the subshell and append to a throwaway copy of the cleanup array.
DETACHED_JOBID=""
detach_submit() {
  local rel="$1" out jobid
  out="$(mktemp)"
  if ! inctr hpc-compose up -f "$rel" --detach >"$out" 2>&1; then
    sed 's/^/    | /' "$out" >&2
    rm -f "$out"
    fail "up --detach failed for $rel"
  fi
  if ! grep -q 'Submitted batch job' "$out"; then
    sed 's/^/    | /' "$out" >&2
    rm -f "$out"
    fail "no sbatch submission for $rel"
  fi
  jobid="$(grep -oE 'Submitted batch job [0-9]+' "$out" | head -n1 | grep -oE '[0-9]+')"
  rm -f "$out"
  [[ -n "$jobid" ]] || fail "could not parse job id for $rel"
  detached_jobids+=("$jobid")
  DETACHED_JOBID="$jobid"
}

# Poll sacct until job $1's allocation State equals $2, up to $3 attempts (1s
# each, default 30). Reads -X (allocation row only) and takes the leading word so
# "CANCELLED by <uid>" matches "CANCELLED".
wait_for_sacct_state() {
  local jobid="$1" want="$2" attempts="${3:-30}" st
  for _ in $(seq 1 "$attempts"); do
    st="$(inctr sacct -j "$jobid" -n -P -X --format=State 2>/dev/null | head -n1 | awk '{print $1}')"
    [[ "$st" == "$want" ]] && return 0
    sleep 1
  done
  return 1
}

# Prints "<scheduler state><TAB><likely cause>" from `debug --format json`, the
# machine-readable diagnosis every user-facing surface shares.
debug_diagnosis() {
  local rel="$1" jobid="$2" json
  json="$(inctr hpc-compose debug -f "$rel" --job-id "$jobid" --format json 2>/dev/null)" \
    || return 1
  python3 - "$json" <<'PY'
import json, sys
summary = json.loads(sys.argv[1])["summary"]
print(f"{summary.get('scheduler_state') or ''}\t{summary.get('likely_cause') or ''}")
PY
}

# Polls until `debug` reports the wanted scheduler state with a likely cause
# that contains the wanted phrase. A just-submitted job has no pending reason
# for a moment, so one reading is not enough.
expect_diagnosis() {
  local label="$1" rel="$2" jobid="$3" want_state="$4" want_cause="$5" attempts="${6:-15}"
  local diagnosis="" state="" cause=""
  for _ in $(seq 1 "$attempts"); do
    diagnosis="$(debug_diagnosis "$rel" "$jobid" || true)"
    state="${diagnosis%%$'\t'*}"
    cause="${diagnosis#*$'\t'}"
    if [[ "$state" == "$want_state" && "$cause" == *"$want_cause"* ]]; then
      pass "$label: debug diagnoses $state as \"$cause\""
      return 0
    fi
    sleep 1
  done
  fail "$label: debug reported state '$state' with cause '$cause' for job $jobid; expected $want_state mentioning '$want_cause'"
}

sacct_job_count() {
  inctr sacct -n -X -P --format=JobID 2>/dev/null | wc -l | tr -d ' '
}

# Accounting rows from just-finished jobs (e.g. the alloc/run block's sruns) can
# commit to slurmdbd many seconds after the client returns, so require a longer
# stable window: 3 consecutive identical readings over up to 30s. A short window
# turns a late-landing stale row into a false "when submitted a job" failure.
wait_for_sacct_count_stable() {
  local attempts=30 previous="" current="" stable=0
  for _ in $(seq 1 "$attempts"); do
    current="$(sacct_job_count)"
    if [[ "$current" == "$previous" ]]; then
      stable=$((stable + 1))
      if (( stable >= 3 )); then
        printf '%s' "$current"
        return 0
      fi
    else
      previous="$current"
      stable=0
    fi
    sleep 1
  done
  printf '%s' "$current"
}

# Runs on EXIT (success or failure). The harness copies specs into an owned
# gitignored work dir before running them; job metadata in that mounted tree
# belongs to the cluster user, whose uid is not the caller's on every engine,
# so clean from inside the still-running container first, then fall back to a
# host-side rm. Any requested teardown happens last, after cleanup, so it fires
# on the failure path too.
finish() {
  if [[ ${#detached_jobids[@]} -gt 0 ]]; then
    for _job in "${detached_jobids[@]}"; do
      inctr_root scancel "$_job" >/dev/null 2>&1 || true
    done
  fi
  # Frozen only when the degraded-telemetry drill fails half-way.
  onnode node1 pkill -CONT -x slurmd >/dev/null 2>&1 || true
  onnode node2 pkill -CONT -x slurmd >/dev/null 2>&1 || true
  # Left behind only when the reservation drill fails half-way.
  if [[ "$reservation_created" == 1 ]]; then
    asroot scontrol delete ReservationName=devcluster-drill >/dev/null 2>&1 || true
  fi
  # The profile drift check raises this limit for a moment.
  if [[ "$short_max_time_changed" == 1 ]]; then
    asroot scontrol update PartitionName=short MaxTime=00:05:00 >/dev/null 2>&1 || true
  fi
  inctr_root rm -rf /workspace/.tmp/devcluster-e2e >/dev/null 2>&1 || true
  rm -rf "$work_dir" 2>/dev/null || true
  if [[ "${DEVCLUSTER_E2E_DOWN:-0}" == "1" ]]; then
    note "Tearing the cluster down"
    "$repo_root/scripts/devcluster.sh" down >/dev/null
  fi
}

# --- 1. boot ---------------------------------------------------------------
note "Booting the dev cluster"
"$repo_root/scripts/devcluster.sh" up >/dev/null
trap finish EXIT

# `devcluster.sh up` already waited for the scheduler; this pins the topology
# the rest of the suite relies on: both compute nodes registered and idle, and
# the login node not a compute node.
note "Checking the cluster topology"
node_states="$(inctr_root sinfo -h -N -o '%N %T' 2>/dev/null | sort -u | tr '\n' ';')"
[[ "$node_states" == "node1 idle;node2 idle;" ]] \
  || fail "expected node1 and node2 idle, got '$node_states' (check: scripts/devcluster.sh logs)"
pass "compute nodes node1 and node2 are idle; the login node runs no slurmd"

# --- 2. run + assert each spec --------------------------------------------
inctr_root rm -rf /workspace/.tmp/devcluster-e2e >/dev/null 2>&1 || true
rm -rf "$work_dir" 2>/dev/null || true
mkdir -p "$work_specs_dir"

shopt -s nullglob
source_specs=("$specs_dir"/*.yaml)
shopt -u nullglob
[[ ${#source_specs[@]} -gt 0 ]] || fail "no specs found under $specs_dir"
cp "${source_specs[@]}" "$work_specs_dir"/

shopt -s nullglob
spec_paths=("$work_specs_dir"/*.yaml)
shopt -u nullglob

for spec_path in "${spec_paths[@]}"; do
  spec="$(basename "$spec_path")"
  expectation="$(expectation_for "$spec")" \
    || fail "no expected outcome registered for $spec (add it to the expectations array)"
  expect_outcome="$(expectation_field "$expectation" outcome)"
  expect_state="$(expectation_field "$expectation" state)"
  expect_exitcode="$(expectation_field "$expectation" exitcode)"
  expect_log="$(expectation_field "$expectation" log)"
  rel="/workspace/.tmp/devcluster-e2e/specs/$spec"
  note "Spec $spec"

  out="$(mktemp)"
  up_status=0
  if inctr hpc-compose up -f "$rel" --watch-mode line >"$out" 2>&1; then
    up_status=0
  else
    up_status=$?
  fi
  if [[ "$expect_outcome" == "success" && "$up_status" == 0 ]]; then
    pass "up exited 0"
  elif [[ "$expect_outcome" == "failure" && "$up_status" != 0 ]]; then
    pass "up exited non-zero as expected ($up_status)"
  else
    sed 's/^/    | /' "$out" >&2
    fail "up exit status $up_status did not match expected outcome '$expect_outcome' for $spec"
  fi

  grep -q 'Submitted batch job' "$out" || { sed 's/^/    | /' "$out" >&2; fail "no sbatch submission for $spec"; }
  jobid="$(grep -oE 'Submitted batch job [0-9]+' "$out" | head -n1 | grep -oE '[0-9]+')"
  [[ -n "$jobid" ]] || fail "could not parse job id for $spec"
  pass "submitted via real sbatch (job $jobid)"
  # Capture ids the post-loop deep-checks reuse.
  case "$spec" in
    artifacts.yaml) artifacts_jobid="$jobid" ;;
    multi-service.yaml) multi_jobid="$jobid" ;;
    multi-node.yaml) multinode_jobid="$jobid" ;;
    simulated-gpu.yaml) gpu_jobid="$jobid" ;;
    hello.yaml) hello_jobid="$jobid" ;;
  esac

  grep -Eq "final state:[[:space:]]+$expect_state" "$out" \
    || fail "watch did not report $expect_state for job $jobid"

  # Authoritative terminal state straight from accounting, not just the watcher.
  # `|| true`: awk's early `exit` can SIGPIPE sacct (pipefail), and a clear
  # empty-row failure below beats a bare set -e abort if the exec itself fails.
  row="$(inctr sacct -j "$jobid" -n -P --format=JobID,State,ExitCode 2>/dev/null \
    | awk -F'|' -v id="$jobid" '$1==id {print $2"|"$3; exit}')" || true
  [[ -n "$row" ]] || fail "sacct returned no row for job $jobid (is the cluster still up?)"
  state="${row%%|*}"
  exitcode="${row##*|}"
  [[ "$state" == "$expect_state" ]] || fail "sacct State=$state (expected $expect_state) for job $jobid"
  if [[ "$expect_exitcode" == "nonzero" ]]; then
    [[ "$exitcode" != "0:0" ]] || fail "sacct ExitCode=$exitcode (expected nonzero) for job $jobid"
  else
    [[ "$exitcode" == "$expect_exitcode" ]] || fail "sacct ExitCode=$exitcode (expected $expect_exitcode) for job $jobid"
  fi
  pass "sacct: $state, ExitCode $exitcode"

  logs="$(inctr hpc-compose logs -f "$rel" --job-id "$jobid" 2>&1 || true)"
  grep -qF "$expect_log" <<< "$logs" \
    || fail "expected log output not found for $spec: '$expect_log'"
  pass "logs contain expected output"

  status_out="$(inctr hpc-compose status -f "$rel" --job-id "$jobid" 2>&1)" \
    || fail "status command failed for job $jobid"
  grep -q "$expect_state" <<< "$status_out" \
    || fail "status did not report $expect_state for job $jobid"
  pass "status renders terminal state"

  ps_out="$(inctr hpc-compose ps -f "$rel" --job-id "$jobid" --format json 2>&1)" \
    || fail "ps command failed for job $jobid"
  grep -q '"services"' <<< "$ps_out" \
    || fail "ps JSON did not include services for job $jobid"
  pass "ps renders service runtime state"

  # stats must not emit the sstat 'Invalid field requested: AllocTRES'
  # notice (AllocTRES is a sacct field, not an sstat one).
  stats_out="$(inctr hpc-compose stats -f "$rel" --job-id "$jobid" 2>&1 || true)"
  if grep -qiE 'AllocTRES|Invalid field requested' <<< "$stats_out"; then
    fail "stats/sstat emitted the AllocTRES field error for job $jobid"
  fi
  pass "stats renders without the sstat AllocTRES error"

  # Beyond the no-AllocTRES-error check: a completed run must render real content
  # in `stats --format json` -- the tracked job id and the authoritative scheduler
  # terminal state -- not just an empty snapshot shell.
  stats_json="$(inctr hpc-compose stats -f "$rel" --job-id "$jobid" --format json 2>&1 || true)"
  grep -q "\"job_id\": \"$jobid\"" <<< "$stats_json" \
    || { printf '%s' "$stats_json" | sed 's/^/    | /' >&2; fail "stats --format json missing job_id $jobid"; }
  grep -q "\"state\": \"$expect_state\"" <<< "$stats_json" \
    || { printf '%s' "$stats_json" | sed 's/^/    | /' >&2; fail "stats --format json did not report scheduler state $expect_state for job $jobid"; }
  pass "stats --format json reports real content (job_id + scheduler state $expect_state)"

  rm -f "$out"
done

# --- 3. artifacts deep-check (real teardown manifest + pull resolution) -----
# Reuses the artifacts.yaml job from the generic loop: once `up` reported
# COMPLETED, teardown collection has copied the declared paths into the tracked
# payload dir and written manifest.json. This is the only real-manifest exercise
# of pull/artifacts (which otherwise just print a placeholder hint).
note "Artifacts deep-check"
[[ -n "$artifacts_jobid" ]] || fail "artifacts.yaml did not run in the generic loop (no captured job id)"
arts_rel="/workspace/.tmp/devcluster-e2e/specs/artifacts.yaml"
# The manifest write can lag the COMPLETED report slightly; retry a few times.
pull_json=""
pull_ok=0
for _ in $(seq 1 10); do
  if pull_json="$(inctr hpc-compose pull -f "$arts_rel" --job-id "$artifacts_jobid" --format json 2>&1)"; then
    pull_ok=1
    break
  fi
  sleep 1
done
if [[ "$pull_ok" != 1 ]]; then
  printf '%s\n' "$pull_json" | sed 's/^/    | /' >&2
  fail "pull never resolved the artifact manifest for job $artifacts_jobid"
fi
files_n="$(printf '%s' "$pull_json" | grep -oE '"files":[[:space:]]*[0-9]+' | grep -oE '[0-9]+' | head -n1)"
if [[ -z "$files_n" || "$files_n" -lt 1 ]]; then
  printf '%s\n' "$pull_json" | sed 's/^/    | /' >&2
  fail "pull reported '${files_n:-?}' collected files (expected > 0) for job $artifacts_jobid"
fi
grep -q 'rsync ' <<< "$pull_json" \
  || fail "pull JSON missing a suggested rsync command for job $artifacts_jobid"
pass "pull resolved a real manifest ($files_n files) and emitted an rsync line"
inctr hpc-compose artifacts -f "$arts_rel" --job-id "$artifacts_jobid" --tarball >/dev/null 2>&1 \
  || fail "artifacts --tarball export failed for job $artifacts_jobid"
inctr bash -lc 'cd /var/cache/hpc-compose/artifacts-export && sha256sum -c _hpc-compose/bundles/default.sha256 && sha256sum -c _hpc-compose/bundles/logs.sha256 && grep -qF "collected log line" bundles/logs/reports/run.log' >/dev/null 2>&1 \
  || fail "artifacts sha256sum -c or named-bundle verification failed for job $artifacts_jobid"
pass "artifacts exported bundles + tarballs, passed sha256sum -c, and populated named bundle logs"

# --- 3a. multi-service complete_on, host.json, metrics & stats --summary ----
note "Multi-service complete_on, host.json, and stats --summary deep-check"
[[ -n "$multi_jobid" ]] || fail "multi-service.yaml did not run in the generic loop (no captured job id)"
multi_rel="/workspace/.tmp/devcluster-e2e/specs/multi-service.yaml"
multi_job_root="$(tracked_job_root "$multi_rel" "$multi_jobid")" \
  || fail "could not resolve tracked job root for multi-service job $multi_jobid"
multi_py_out="$(inctr_i python3 - "$multi_job_root" <<'PY'
import json, pathlib, sys

root = pathlib.Path(sys.argv[1])
host = json.loads((root / "host.json").read_text())
assert host.get("kernel"), f"host.json missing kernel: {host}"
assert host.get("slurm_version"), f"host.json missing slurm_version: {host}"

state = json.loads((root / "state.json").read_text())
assert state.get("job_status") == "COMPLETED", f"expected COMPLETED state.json: {state}"
services = {svc["service_name"]: svc for svc in state.get("services", [])}
server = services["server"]
assert server.get("started_at") is not None, f"server missing started_at: {server}"
assert server.get("ready_at") is not None and server["ready_at"] >= server["started_at"], (
    f"server ready_at ({server.get('ready_at')}) < started_at ({server.get('started_at')})"
)
assert server.get("stop_reason") == "completed_trigger", f"expected completed_trigger stop_reason: {server}"
assert server.get("first_failure_exit_code") is None, f"unexpected server first_failure: {server}"

metrics_dir = root / "metrics"
meta = json.loads((metrics_dir / "meta.json").read_text())
assert meta.get("collectors"), f"metrics/meta.json missing collectors: {meta}"
cpu_rows = [json.loads(line) for line in (metrics_dir / "cpu.jsonl").read_text().splitlines() if line.strip()]
assert len(cpu_rows) >= 2, f"expected >=2 cpu.jsonl samples, got {len(cpu_rows)}"
cov_rows = [json.loads(line) for line in (metrics_dir / "coverage.jsonl").read_text().splitlines() if line.strip()]
assert len(cov_rows) >= 1, f"expected >=1 coverage.jsonl row, got {len(cov_rows)}"
print("3a-ok")
PY
)" || fail "multi-service state/host/metrics inspection failed for job $multi_jobid"
grep -q '^3a-ok$' <<< "$multi_py_out" \
  || fail "multi-service container python check did not run (output: $multi_py_out)"
pass "multi-service: host.json, ready_at, complete_on stop_reason, cpu.jsonl, coverage.jsonl verified"

multi_summary_err="$(mktemp)"
multi_summary_json="$(inctr hpc-compose stats -f "$multi_rel" --job-id "$multi_jobid" --summary --format json 2>"$multi_summary_err")" \
  || { sed 's/^/    | /' "$multi_summary_err" >&2; rm -f "$multi_summary_err"; fail "stats --summary --format json failed for job $multi_jobid"; }
rm -f "$multi_summary_err"
python3 - "$multi_summary_json" <<'PY' || fail "stats --summary JSON assertions failed for job $multi_jobid"
import json, sys

data = json.loads(sys.argv[1])
summary = data.get("summary") or {}
host = data.get("host_facts") or {}
assert host.get("kernel"), f"stats --summary missing host_facts.kernel: {host}"
assert host.get("slurm_version"), f"stats --summary missing host_facts.slurm_version: {host}"
obs = summary.get("observed_seconds")
assert isinstance(obs, (int, float)) and obs > 0, f"expected observed_seconds > 0, got {summary}"
cpu = summary.get("cpu_util_pct") or {}
assert isinstance(cpu.get("mean"), (int, float)), f"expected numeric cpu_util_pct.mean, got {summary}"
PY
pass "multi-service: stats --summary reports numeric CPU utilization, observed_seconds > 0, and host_facts"

# --- 3a'. multi-node placement and allocation-wide telemetry -----------------
# Reuses the generic-loop multi-node job. Its two services were placed on
# different nodes of a two-node allocation, and the client only succeeded
# because it reached the server by node hostname over the cluster network.
note "Multi-node placement and telemetry deep-check"
mn_rel="/workspace/.tmp/devcluster-e2e/specs/multi-node.yaml"
[[ -n "${multinode_jobid:-}" ]] || fail "multi-node job id was not captured by the generic loop"
mn_status="$(inctr hpc-compose status -f "$mn_rel" --job-id "$multinode_jobid" --format json 2>/dev/null)" \
  || fail "multi-node: status --format json failed for job $multinode_jobid"
mn_placement="$(python3 - "$mn_status" <<'PY'
import json, sys
nodes = {s["service_name"]: s.get("nodelist") for s in json.loads(sys.argv[1])["services"]}
print(f"{nodes.get('server')} {nodes.get('client')}")
PY
)"
case "$mn_placement" in
  "node1 node2"|"node2 node1") pass "status places server and client on different compute nodes ($mn_placement)" ;;
  *) fail "multi-node: expected server and client on node1/node2, one each; status says '$mn_placement'" ;;
esac
mn_root="$(tracked_job_root "$mn_rel" "$multinode_jobid")" \
  || fail "multi-node: could not resolve the job root for job $multinode_jobid"
mn_coverage="$(inctr cat "$mn_root/metrics/coverage.jsonl" 2>/dev/null || true)"
python3 - "$mn_coverage" <<'PY' || fail "multi-node: no CPU sampler tick covered both nodes (coverage.jsonl)"
import json, sys
rows = [json.loads(line) for line in sys.argv[1].splitlines() if line.strip()]
complete = [
    row for row in rows
    if row.get("collector") == "cpu" and row.get("expected_nodes") == 2 and row.get("observed_nodes") == 2
]
sys.exit(0 if complete else 1)
PY
pass "the CPU sampler on the batch node collected from both nodes (coverage.jsonl: 2 of 2)"
mn_stats="$(inctr hpc-compose stats -f "$mn_rel" --job-id "$multinode_jobid" 2>&1 || true)"
if ! grep -q 'node1' <<< "$mn_stats" || ! grep -q 'node2' <<< "$mn_stats"; then
  printf '%s\n' "$mn_stats" | sed 's/^/    | /' >&2
  fail "multi-node: stats did not render a CPU row for each node"
fi
pass "stats renders a CPU row for node1 and node2"

# --- 3a''. simulated GPUs ----------------------------------------------------
# node2 offers two GRES devices and a stand-in nvidia-smi
# (dev-cluster/gres.conf, dev-cluster/simgpu/nvidia-smi). The job asked for
# both and claimed one. None of the numbers is a measurement; what is checked
# is that Slurm scheduled and accounted the GPUs and that every GPU surface of
# hpc-compose carries what the stand-in reported.
note "Simulated GPU deep-check (scheduling, GPU metrics, host facts, idle-GPU accounting)"
gpu_rel="/workspace/.tmp/devcluster-e2e/specs/simulated-gpu.yaml"
[[ -n "${gpu_jobid:-}" ]] || fail "simulated-gpu job id was not captured by the generic loop"
gpu_tres="$(inctr sacct -j "$gpu_jobid" -n -P -X --format=AllocTRES,NodeList 2>/dev/null | head -n1)"
[[ "$gpu_tres" == *gres/gpu=2*"|node2" ]] \
  || fail "simulated GPU: sacct should show two allocated GPUs on node2, got '$gpu_tres'"
pass "simulated GPU: Slurm allocated and accounted both GPUs of node2 ($gpu_tres)"
gpu_logs="$(inctr hpc-compose logs -f "$gpu_rel" --job-id "$gpu_jobid" 2>&1 || true)"
grep -qF 'Slurm granted GPUs 0,1 on node2' <<< "$gpu_logs" \
  || { printf '%s\n' "$gpu_logs" | sed 's/^/    | /' >&2; fail "simulated GPU: the service did not see CUDA_VISIBLE_DEVICES=0,1"; }
pass "simulated GPU: the service saw CUDA_VISIBLE_DEVICES=0,1"
gpu_stats="$(inctr hpc-compose stats -f "$gpu_rel" --job-id "$gpu_jobid" --summary --format json 2>/dev/null)" \
  || fail "simulated GPU: stats --summary --format json failed for job $gpu_jobid"
gpu_root="$(tracked_job_root "$gpu_rel" "$gpu_jobid")" \
  || fail "simulated GPU: could not resolve the job root for job $gpu_jobid"
gpu_rows="$(inctr cat "$gpu_root/metrics/gpu.jsonl" 2>/dev/null)" \
  || fail "simulated GPU: the job recorded no gpu.jsonl"
gpu_process_rows="$(inctr cat "$gpu_root/metrics/gpu_processes.jsonl" 2>/dev/null || true)"
python3 - "$gpu_stats" "$gpu_rows" "$gpu_process_rows" <<'PY' || fail "simulated GPU: telemetry did not match what the stand-in reported"
import json, sys

stats = json.loads(sys.argv[1])
rows = [json.loads(line) for line in sys.argv[2].splitlines() if line.strip()]
processes = [json.loads(line) for line in sys.argv[3].splitlines() if line.strip()]

# Host facts name both devices.
facts = [gpu["name"] for gpu in stats["host_facts"]["gpus"]]
assert facts == ["hpc-compose simulated GPU"] * 2, f"host facts: {facts}"

# The snapshot counts each device of node2 once.
nodes = stats["sampler"]["gpu"]["nodes"]
assert [(node["node"], node["gpu_count"]) for node in nodes] == [("node2", 2)], f"gpu nodes: {nodes}"

# The claimed GPU was sampled busy, the other never.
assert {row["node"] for row in rows} == {"node2"}, "gpu rows from an unexpected node"
busy = [row for row in rows if row["index"] == "0" and row["utilization_gpu"] == "85"]
assert busy and all(row["memory_used_mib"] == "6144" for row in busy), "GPU 0 was never sampled as claimed"
assert all(row["utilization_gpu"] == "0" for row in rows if row["index"] == "1"), "GPU 1 was sampled busy"
claims = [row for row in processes if row["gpu_uuid"] == "GPU-SIMULATED-node2-0" and row["used_memory_mib"] == "6144"]
assert claims, f"no process row for the claim on GPU 0: {processes}"

# The summary derives peak memory and idle time from those samples.
summary = stats["summary"]
assert summary["peak_gpu_memory_mib"] == 6144, summary
assert summary["gpu_util_pct"]["max"] == 42.5, summary["gpu_util_pct"]  # (85 + 0) / 2
assert summary["idle_gpu_seconds"] > 0, summary
print(f"idle GPU time {summary['idle_gpu_seconds']} s, peak memory {summary['peak_gpu_memory_mib']} MiB")
PY
pass "simulated GPU: host facts, per-device samples, the process row and the summary agree with the stand-in"

# --- 3a'''. degraded telemetry: a node stops answering the sampler -----------
# The sampler runs in the batch script on the first node and reaches the other
# node through srun, which needs that node's slurmd. Freezing slurmd there for
# a few seconds makes exactly those ticks time out; job steps that already run
# on the node are not affected. The run must record the gap and still succeed.
note "Degraded telemetry drill (one compute node stops answering the sampler)"
dg_out="$(mktemp)"
if ! inctr env DEVCLUSTER_CLIENT_SECONDS=20 hpc-compose up -f "$mn_rel" --detach >"$dg_out" 2>&1; then
  sed 's/^/    | /' "$dg_out" >&2
  rm -f "$dg_out"
  fail "degraded drill: up --detach failed"
fi
dg_jobid="$(grep -oE 'Submitted batch job [0-9]+' "$dg_out" | head -n1 | grep -oE '[0-9]+' || true)"
rm -f "$dg_out"
[[ -n "$dg_jobid" ]] || fail "degraded drill: could not parse the job id"
detached_jobids+=("$dg_jobid")
dg_ready=0
for _ in $(seq 1 60); do
  dg_client_log="$(inctr hpc-compose logs -f "$mn_rel" --job-id "$dg_jobid" --service client 2>/dev/null || true)"
  if grep -q 'client: server answered' <<< "$dg_client_log"; then
    dg_ready=1
    break
  fi
  sleep 1
done
[[ "$dg_ready" == 1 ]] || fail "degraded drill: the client of job $dg_jobid never started"
dg_batch_node="$(inctr squeue -h -j "$dg_jobid" -o '%B' 2>/dev/null | head -n1)"
case "$dg_batch_node" in
  node1) dg_frozen_node=node2 ;;
  node2) dg_frozen_node=node1 ;;
  *) fail "degraded drill: unexpected batch node '$dg_batch_node' for job $dg_jobid" ;;
esac
onnode "$dg_frozen_node" pkill -STOP -x slurmd || fail "degraded drill: could not freeze slurmd on $dg_frozen_node"
sleep 6
onnode "$dg_frozen_node" pkill -CONT -x slurmd || fail "degraded drill: could not resume slurmd on $dg_frozen_node"
pass "froze slurmd on $dg_frozen_node for 6 s while job $dg_jobid sampled both nodes from $dg_batch_node"
wait_for_sacct_state "$dg_jobid" COMPLETED 90 \
  || fail "degraded drill: job $dg_jobid did not reach COMPLETED (a telemetry gap must not fail the job)"
pass "job $dg_jobid COMPLETED despite the telemetry gap"
dg_root="$(tracked_job_root "$mn_rel" "$dg_jobid")" \
  || fail "degraded drill: could not resolve the job root for job $dg_jobid"
dg_coverage="$(inctr cat "$dg_root/metrics/coverage.jsonl" 2>/dev/null || true)"
dg_meta="$(inctr cat "$dg_root/metrics/meta.json" 2>/dev/null || true)"
# The check prints the warning prefix `stats` must show for this run. A gap the
# sampler has recovered from (its last three ticks saw every node) is reported
# as TELEMETRY GAPS; a collector that is still incomplete on one of those ticks
# is reported as TELEMETRY DEGRADED. The freeze ends well before the client
# does, so TELEMETRY GAPS is the usual outcome; reading it off the recorded
# ticks keeps the check exact when a slow host leaves fewer clean ticks.
dg_stats_flag="$(python3 - "$dg_coverage" "$dg_meta" <<'PY'
import json, sys
rows = [json.loads(line) for line in sys.argv[1].splitlines() if line.strip()]
cpu = [row for row in rows if row.get("collector") == "cpu"]
gaps = [
    row for row in cpu
    if row.get("expected_nodes") == 2 and row.get("observed_nodes") == 1
    and row.get("degraded") is True and row.get("reason") == "sampler_timeout"
]
if not gaps:
    sys.exit("coverage.jsonl has no tick with 1 of 2 nodes and reason sampler_timeout")
if not any(row.get("observed_nodes") == 2 for row in cpu):
    sys.exit("coverage.jsonl has no complete tick; the sampler never saw both nodes")
collectors = {c["name"]: c for c in json.loads(sys.argv[2])["collectors"]}
coverage = collectors["cpu"].get("coverage") or {}
if coverage.get("degraded") is not True or not coverage.get("degraded_ticks"):
    sys.exit(f"meta.json does not keep the run marked as degraded: {coverage}")


def incomplete(row):
    expected = row.get("expected_nodes") or 0
    observed = row.get("observed_nodes") or 0
    scope_unknown = row.get("scope", "unknown") == "unknown"
    return (
        row.get("degraded") is True
        or observed == 0
        or observed < expected
        or (scope_unknown and expected > 1)
    )


recovered = not any(incomplete(row) for row in cpu[-3:])
print("TELEMETRY GAPS" if recovered else "TELEMETRY DEGRADED")
PY
)" || fail "degraded drill: the telemetry gap was not recorded as expected"
case "$dg_stats_flag" in
  "TELEMETRY GAPS" | "TELEMETRY DEGRADED") ;;
  *) fail "degraded drill: could not tell from coverage.jsonl which telemetry warning to expect" ;;
esac
pass "coverage.jsonl records the tick with 1 of 2 nodes (sampler_timeout); meta.json keeps the run marked degraded"
dg_stats="$(inctr hpc-compose stats -f "$mn_rel" --job-id "$dg_jobid" 2>&1 || true)"
if ! grep -qF -- "$dg_stats_flag" <<< "$dg_stats"; then
  printf '%s\n' "$dg_stats" | sed 's/^/    | /' >&2
  fail "degraded drill: stats did not report the telemetry gap as $dg_stats_flag"
fi
pass "stats reports the gap as $dg_stats_flag instead of presenting partial numbers as complete"

# --- 3a''''. the degraded run as a publish-safe bundle, replayed offline -----
# The run with the telemetry gap is the one whose caveat must survive
# publication. Export it, verify the bundle, then read it the way a reviewer
# does: from a copy moved out of the project, without Slurm. The replay runs
# with an empty environment whose PATH holds hpc-compose and no Slurm command,
# so it cannot have asked the scheduler anything.
note "Bundle block (jobs export, export --verify, offline replay of the degraded run)"
bundle_dir="/workspace/.tmp/devcluster-e2e/bundle-$dg_jobid"
moved_bundle="/tmp/devcluster-e2e-bundle-$dg_jobid"
offline_replay() {
  "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" --workdir /tmp "$container" \
    env -i PATH=/usr/local/bin HOME=/tmp hpc-compose "$@"
}
dg_live_summary="$(inctr hpc-compose stats -f "$mn_rel" --job-id "$dg_jobid" --summary --format json 2>/dev/null)" \
  || fail "bundle: stats --summary --format json failed for job $dg_jobid"
bundle_export="$(inctr hpc-compose jobs export -f "$mn_rel" --job-id "$dg_jobid" --out "$bundle_dir" --format json 2>&1)" \
  || { printf '%s\n' "$bundle_export" | sed 's/^/    | /' >&2; fail "bundle: jobs export failed for job $dg_jobid"; }
bundle_verify="$(inctr hpc-compose jobs export --offline --verify "$bundle_dir" --format json 2>&1)" \
  || { printf '%s\n' "$bundle_verify" | sed 's/^/    | /' >&2; fail "bundle: jobs export --verify rejected a bundle it had just written"; }
python3 - "$bundle_export" "$bundle_verify" "$dg_jobid" <<'PY' || fail "bundle: export or verification did not report what was expected"
import json, sys
export, verify, job = json.loads(sys.argv[1]), json.loads(sys.argv[2])["verify"], sys.argv[3]
receipt = export["export"]["receipt"]
assert receipt["primary_job_id"] == job and receipt["replay_verified"] is True, receipt
assert verify["verified"] is True and verify["jobs_replayed"] == [job], verify
assert verify["files_verified"] == export["export"]["file_count"], (verify["files_verified"], export["export"]["file_count"])
# Both compute nodes of the allocation were renamed.
assert verify["redaction"]["hostnames_pseudonymized"] == 2, verify["redaction"]
PY
pass "jobs export wrote a sealed bundle of job $dg_jobid; jobs export --verify accepts it"
if inctr grep -rqE 'node[12]|researcher' "$bundle_dir"; then
  inctr grep -rlE 'node[12]|researcher' "$bundle_dir" | sed 's/^/    | /' >&2
  fail "bundle: a compute node name or the cluster user's name is still in the bundle"
fi
pass "the bundle names neither a compute node nor the cluster user"
inctr sh -c "rm -rf '$moved_bundle' && cp -R '$bundle_dir' '$moved_bundle'" \
  || fail "bundle: could not copy the bundle to $moved_bundle"
if inctr env -i PATH=/usr/local/bin sacct --version >/dev/null 2>&1; then
  fail "bundle: the replay environment still finds sacct; the offline check would prove nothing"
fi
replay_summary="$(offline_replay stats --offline --archive-root "$moved_bundle" --job-id "$dg_jobid" --summary --format json 2>&1)" \
  || { printf '%s\n' "$replay_summary" | sed 's/^/    | /' >&2; fail "bundle: offline stats --summary failed on the moved bundle"; }
python3 - "$dg_live_summary" "$replay_summary" <<'PY' || fail "bundle: the offline replay does not reproduce the live run summary"
import json, sys
live, replay = json.loads(sys.argv[1])["summary"], json.loads(sys.argv[2])["summary"]
assert live == replay, f"live {live} != replayed {replay}"
assert replay["uncovered_seconds"] > 0 and replay["coverage_ratio"] < 1, replay
print(f"coverage {replay['coverage_ratio']}, {replay['uncovered_seconds']} s uncovered of {replay['observed_seconds'] + replay['uncovered_seconds']} s")
PY
replay_stats="$(offline_replay stats --offline --archive-root "$moved_bundle" --job-id "$dg_jobid" 2>&1 || true)"
if ! grep -qF -- "$dg_stats_flag" <<< "$replay_stats" || ! grep -q 'node-01' <<< "$replay_stats" || ! grep -q 'node-02' <<< "$replay_stats"; then
  printf '%s\n' "$replay_stats" | sed 's/^/    | /' >&2
  fail "bundle: the offline stats view lost the $dg_stats_flag warning or the renamed nodes"
fi
pass "offline replay without Slurm reproduces the run summary, keeps $dg_stats_flag, and shows nodes as node-01/node-02"
inctr sh -c "printf ' ' >>'$moved_bundle/.hpc-compose/$dg_jobid/host.json'" \
  || fail "bundle: could not modify the moved bundle"
bundle_tampered="$(inctr hpc-compose jobs export --offline --verify "$moved_bundle" 2>&1)" \
  && fail "bundle: jobs export --verify accepted a bundle with a modified file"
grep -q 'SHA-256 mismatch' <<< "$bundle_tampered" \
  || { printf '%s\n' "$bundle_tampered" | sed 's/^/    | /' >&2; fail "bundle: verification failed for another reason than the modified file"; }
pass "jobs export --verify rejects the bundle after one byte changes (SHA-256 mismatch)"
inctr rm -rf "$moved_bundle" >/dev/null 2>&1 || true

# --- 3b. read-side smoke pack + restart-hook (reuse generic-loop job ids) ----
# Cheap: drive the tracked-state readers against genuine teardown artifacts
# (final state, metrics, slurmd logs) rather than fixture state files.
note "Read-side smoke pack"
[[ -n "$hello_jobid" ]] || fail "hello.yaml did not run (no job id for the read-side pack)"
hello_rel="/workspace/.tmp/devcluster-e2e/specs/hello.yaml"
inctr hpc-compose debug --job-id "$hello_jobid" -f "$hello_rel" >/dev/null 2>&1 \
  || fail "debug failed for job $hello_jobid"
grep -qw "$hello_jobid" < <(inctr hpc-compose jobs list 2>&1) \
  || fail "jobs list did not include tracked job $hello_jobid"
inctr hpc-compose clean -f "$hello_rel" --all --dry-run >/dev/null 2>&1 \
  || fail "clean --all --dry-run failed"
pass "debug/jobs/clean render over a real run"

# --- 3b'. metrics-probe: exercise the real perf_event_open / NVML probe ------
# The unit suite only drives mocks; this runs the genuine SYS_perf_event_open
# syscall and NVML dlopen on the real kernel, so an ABI/attr-size regression in
# the highest-risk unsafe code is caught here (degraded-but-not-crashed is fine).
note "metrics-probe (real capability probe)"
probe_json="$(inctr hpc-compose metrics-probe --duration-seconds 1 --format json 2>&1)" \
  || fail "metrics-probe exited non-zero: $probe_json"
grep -q '"perf_event_open"' <<< "$probe_json" \
  || fail "metrics-probe JSON missing the perf_event_open capability block"
grep -q '"schema_version"' <<< "$probe_json" \
  || fail "metrics-probe JSON missing schema_version"
pass "metrics-probe runs the real capability probe and emits structured JSON"

# --- 3c. dry-run: render the real sbatch, submit nothing --------------------
# The dev cluster is the safe place to preview a run: `up --dry-run` renders the
# exact sbatch it would submit and stops -- nothing reaches the scheduler. Prove
# that against the LIVE controller: accounting and the queue must be unchanged.
note "Dry-run block (renders the sbatch, submits nothing)"
dry_rel="/workspace/.tmp/devcluster-e2e/specs/hello.yaml"
rendered="/workspace/.tmp/devcluster-e2e/specs/hpc-compose.sbatch"
inctr rm -f "$rendered" >/dev/null 2>&1 || true
acct_before="$(inctr sacct -n -X -P --format=JobID 2>/dev/null | wc -l | tr -d ' ')"
queue_before="$(inctr squeue -h 2>/dev/null | wc -l | tr -d ' ')"
dry_out="$(mktemp)"
if ! inctr hpc-compose up -f "$dry_rel" --dry-run >"$dry_out" 2>&1; then
  sed 's/^/    | /' "$dry_out" >&2; rm -f "$dry_out"; fail "up --dry-run exited nonzero"
fi
grep -Eq 'sbatch submission skipped|skipping sbatch submission' "$dry_out" \
  || { sed 's/^/    | /' "$dry_out" >&2; rm -f "$dry_out"; fail "dry-run did not report skipping submission"; }
if grep -q 'Submitted batch job' "$dry_out"; then
  sed 's/^/    | /' "$dry_out" >&2; rm -f "$dry_out"; fail "dry-run reported an sbatch submission"
fi
rm -f "$dry_out"
acct_after="$(inctr sacct -n -X -P --format=JobID 2>/dev/null | wc -l | tr -d ' ')"
queue_after="$(inctr squeue -h 2>/dev/null | wc -l | tr -d ' ')"
# sacct rows are monotonic (a real submit always adds one), so this is the
# authoritative "submitted nothing" check. squeue can only shrink as a prior
# job drains, so assert it never GREW (a dry-run submission would grow it).
[[ "$acct_after" == "$acct_before" ]] \
  || fail "dry-run changed the accounting job count ($acct_before -> $acct_after)"
[[ "$queue_after" -le "$queue_before" ]] \
  || fail "dry-run enqueued a job ($queue_before -> $queue_after)"
pass "dry-run submitted nothing (sacct=$acct_after, squeue=$queue_after unchanged)"
# The rendered script is a real, submittable sbatch -- a faithful preview.
inctr test -f "$rendered" || fail "dry-run did not render a submission script at $rendered"
inctr grep -q '^#SBATCH ' "$rendered" || fail "rendered dry-run script has no #SBATCH directives"
inctr grep -q 'dev-cluster-hello' "$rendered" || fail "rendered dry-run script is not the hello spec"
pass "dry-run rendered a valid sbatch for the spec"
# JSON contract: a machine reader sees submitted=false, job_id=null, dry_run=true.
dry_json="$(inctr hpc-compose up -f "$dry_rel" --dry-run --format json 2>&1)" \
  || fail "dry-run --format json failed"
grep -q '"submitted": false' <<< "$dry_json" \
  || { printf '%s' "$dry_json" | sed 's/^/    | /' >&2; fail "dry-run JSON missing submitted=false"; }
grep -q '"job_id": null' <<< "$dry_json" \
  || fail "dry-run JSON missing job_id=null"
pass "dry-run JSON reports submitted=false, job_id=null"
inctr rm -f "$rendered" >/dev/null 2>&1 || true

# --- 3d. read-side affordances over the live scheduler (diff) ----------------
# diff compares two real tracked runs.
note "Read-side affordance pack (diff)"

# diff needs two real runs of the same spec: reuse the generic-loop hello job and
# submit one more, then assert a pairwise render and an N-way matrix.
[[ -n "$hello_jobid" ]] || fail "diff: no hello job id captured from the generic loop"
diff_out="$(mktemp)"
if ! inctr hpc-compose up -f "$hello_rel" --watch-mode line >"$diff_out" 2>&1; then
  sed 's/^/    | /' "$diff_out" >&2; rm -f "$diff_out"; fail "diff: second hello run failed"
fi
hello_jobid2="$(grep -oE 'Submitted batch job [0-9]+' "$diff_out" | head -n1 | grep -oE '[0-9]+')"
rm -f "$diff_out"
[[ -n "$hello_jobid2" ]] || fail "diff: could not parse the second hello job id"
diff_text="$(inctr hpc-compose diff "$hello_jobid" "$hello_jobid2" -f "$hello_rel" 2>&1)" \
  || fail "diff (pairwise) failed for $hello_jobid -> $hello_jobid2"
grep -q "$hello_jobid -> $hello_jobid2" <<< "$diff_text" \
  || { printf '%s' "$diff_text" | sed 's/^/    | /' >&2; fail "diff missing the pairwise header"; }
grep -qE '^(Outcome|Resources|Config):' <<< "$diff_text" \
  || fail "diff did not render the comparison sections"
pass "diff renders a pairwise comparison of two real runs ($hello_jobid -> $hello_jobid2)"
diff_json="$(inctr hpc-compose diff --jobs "$hello_jobid,$hello_jobid2" --format json -f "$hello_rel" 2>&1)" \
  || fail "diff (N-way matrix json) failed"
grep -q '"runs"' <<< "$diff_json" || fail "diff matrix json missing the runs[] array"
pass "diff renders an N-way matrix (json)"

# --- 4. dedicated blocks (specs the generic up/watch loop cannot drive) -----
# These live under specs/_extra/ (the generic loop only globs specs/*.yaml) and
# need bespoke flows: --detach + polling, multi-job orchestration, scancel.
note "Staging dedicated-block specs"
inctr rm -rf /workspace/.tmp/devcluster-e2e/specs/_extra >/dev/null 2>&1 || true
shopt -s nullglob
extra_specs=("$specs_dir"/_extra/*.yaml)
shopt -u nullglob
[[ ${#extra_specs[@]} -gt 0 ]] || fail "no specs found under $specs_dir/_extra"
mkdir -p "$work_specs_dir/_extra"
cp "${extra_specs[@]}" "$work_specs_dir/_extra"/
# Every _extra spec must be handled by a block below; fail loudly on a new one so
# it can never be silently skipped (mirrors the generic loop's spec registry).
handled_extra=(array.yaml long-running.yaml dep-producer.yaml dep-consumer.yaml resume.yaml watch-tui.yaml test-pass.yaml test-fail.yaml down.yaml graceful-control.yaml walltime.yaml deadline.yaml reservation.yaml)
for ex in "${extra_specs[@]}"; do
  exb="$(basename "$ex")"
  found=0
  for h in "${handled_extra[@]}"; do
    [[ "$h" == "$exb" ]] && { found=1; break; }
  done
  [[ "$found" == 1 ]] \
    || fail "no dedicated block handles _extra spec '$exb' (add one in scripts/devcluster_e2e.sh)"
done

# 4-drills. Failure drills, part 1: states a healthy run never reaches. The
# walltime and deadline jobs need one to two minutes to reach their terminal state,
# so they are submitted here and checked at the end of the suite (part 2) while
# the blocks in between run. Each diagnosis is read from `debug --format json`.
note "Failure drills: submit (walltime, held job with a deadline, reservation)"
walltime_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/walltime.yaml"
deadline_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/deadline.yaml"
reservation_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/reservation.yaml"
detach_submit "$walltime_rel"
walltime_jobid="$DETACHED_JOBID"
pass "walltime drill submitted (job $walltime_jobid, two-minute limit, USR1 warning ahead of it)"
# Submitted with --hold and a deadline: PENDING/JobHeldUser now, DEADLINE later.
detach_submit "$deadline_rel"
deadline_jobid="$DETACHED_JOBID"
expect_diagnosis "held job $deadline_jobid" "$deadline_rel" "$deadline_jobid" PENDING "held by its owner"
# An advance reservation a day ahead: far enough that it cannot delay any job
# of this suite, and deleted again before the next block submits.
asroot scontrol create reservation ReservationName=devcluster-drill \
  StartTime=now+1day Duration=1 Users="$DEVCLUSTER_USER" Nodes=ALL >/dev/null \
  || fail "reservation drill: could not create the reservation"
reservation_created=1
detach_submit "$reservation_rel"
reservation_jobid="$DETACHED_JOBID"
expect_diagnosis "reserved job $reservation_jobid" "$reservation_rel" "$reservation_jobid" PENDING "advance reservation"
inctr scancel "$reservation_jobid" >/dev/null 2>&1 \
  || fail "reservation drill: could not cancel job $reservation_jobid"
asroot scontrol delete ReservationName=devcluster-drill >/dev/null \
  || fail "reservation drill: could not delete the reservation"
reservation_created=0

# Site policy. The cluster has partitions with their own nodes and limits, an
# enforced account, and a QOS limit (dev-cluster/slurm.conf). specs/_policy
# holds a base spec that fits the site and overlays that each break one rule.
# Checked: what the cluster profile says before submission, what sbatch says,
# and what `debug` says about a job the scheduler will not start.
note "Site policy block (cluster profile, sbatch rejections, pending reasons)"
policy_rel="/workspace/.tmp/devcluster-e2e/specs/_policy"
committed_profile="/workspace/dev-cluster/cluster-profile.toml"
shopt -s nullglob
policy_specs=("$specs_dir"/_policy/*.yaml)
shopt -u nullglob
[[ ${#policy_specs[@]} -gt 0 ]] || fail "no specs found under $specs_dir/_policy"
inctr rm -rf "$policy_rel" >/dev/null 2>&1 || true
mkdir -p "$work_specs_dir/_policy"
cp "${policy_specs[@]}" "$work_specs_dir/_policy"/

# The committed profile describes exactly this cluster, and the drift check
# notices when the cluster changes under it.
drift_out="$(mktemp)"
inctr hpc-compose doctor cluster-report --check --against "$committed_profile" >"$drift_out" 2>&1 \
  || { sed 's/^/    | /' "$drift_out" >&2; fail "the cluster differs from $committed_profile (regenerate it with 'just dev-cluster-profile' if the change is intended)"; }
pass "cluster-report --check: the cluster matches the committed cluster profile"
asroot scontrol update PartitionName=short MaxTime=00:07:00 >/dev/null \
  || fail "could not change the time limit of the short partition"
short_max_time_changed=1
if inctr hpc-compose doctor cluster-report --check --against "$committed_profile" >"$drift_out" 2>&1; then
  fail "cluster-report --check did not notice a changed partition time limit"
fi
grep -qF 'partitions[short].max_time: 5:00 -> 7:00' "$drift_out" \
  || { sed 's/^/    | /' "$drift_out" >&2; fail "cluster-report --check did not name the changed limit"; }
asroot scontrol update PartitionName=short MaxTime=00:05:00 >/dev/null \
  || fail "could not restore the time limit of the short partition"
short_max_time_changed=0
inctr hpc-compose doctor cluster-report --check --against "$committed_profile" >"$drift_out" 2>&1 \
  || { sed 's/^/    | /' "$drift_out" >&2; fail "the cluster still differs from the profile after restoring the limit"; }
rm -f "$drift_out"
pass "cluster-report --check: a changed partition time limit is reported as drift, and clears when restored"

# A user's own profile, generated on the login node where `validate` finds it.
inctr hpc-compose doctor cluster-report --out "$policy_rel/.hpc-compose/cluster.toml" >/dev/null 2>&1 \
  || fail "doctor cluster-report could not write a cluster profile"

# Prints the cluster-profile warnings `validate` reports for the base spec plus
# an optional overlay, one per line.
policy_warnings() {
  local overlay="${1:-}" json
  local -a files=(-f "$policy_rel/base.yaml")
  [[ -z "$overlay" ]] || files+=(-f "$policy_rel/$overlay.yaml")
  json="$(inctr hpc-compose validate "${files[@]}" --format json 2>/dev/null)" || return 1
  python3 - "$json" <<'PY'
import json, sys
for warning in json.loads(sys.argv[1]).get("cluster_warnings", []):
    print(warning)
PY
}
policy_expect_warning() {
  local overlay="$1" want="$2" warnings
  warnings="$(policy_warnings "$overlay")" || fail "policy: validate failed for overlay $overlay"
  [[ "$warnings" == *"$want"* ]] \
    || fail "policy: overlay $overlay should warn about \"$want\", validate reported: ${warnings:-nothing}"
  pass "validate warns before submission: $warnings"
}
policy_expect_no_warning() {
  local overlay="${1:-}" warnings
  warnings="$(policy_warnings "$overlay")" || fail "policy: validate failed for ${overlay:-the base spec}"
  [[ -z "$warnings" ]] || fail "policy: ${overlay:-the base spec} should not warn, validate reported: $warnings"
}
# Submits the base spec plus OVERLAY with `up --detach`. Further arguments are
# NAME=VALUE pairs for the submitting environment. Sets $DETACHED_JOBID.
policy_submit() {
  local overlay="$1" out jobid
  shift
  out="$(mktemp)"
  if ! inctr env "$@" hpc-compose up -f "$policy_rel/base.yaml" -f "$policy_rel/$overlay.yaml" \
    --detach >"$out" 2>&1; then
    sed 's/^/    | /' "$out" >&2
    rm -f "$out"
    fail "policy: up --detach failed for overlay $overlay"
  fi
  jobid="$(grep -oE 'Submitted batch job [0-9]+' "$out" | head -n1 | grep -oE '[0-9]+' || true)"
  rm -f "$out"
  [[ -n "$jobid" ]] || fail "policy: could not parse the job id for overlay $overlay"
  detached_jobids+=("$jobid")
  DETACHED_JOBID="$jobid"
}
# OVERLAY must be refused by sbatch with a message containing WANT. With
# HINT=hint, hpc-compose must add how to list the valid combinations.
policy_expect_rejection() {
  local overlay="$1" want="$2" hint="${3:-}" out
  out="$(mktemp)"
  if inctr hpc-compose up -f "$policy_rel/base.yaml" -f "$policy_rel/$overlay.yaml" --detach >"$out" 2>&1; then
    sed 's/^/    | /' "$out" >&2
    rm -f "$out"
    fail "policy: overlay $overlay was accepted, expected sbatch to refuse it"
  fi
  if ! grep -qF "$want" "$out"; then
    sed 's/^/    | /' "$out" >&2
    rm -f "$out"
    fail "policy: overlay $overlay was refused without \"$want\""
  fi
  if [[ "$hint" == "hint" ]] && ! grep -qF 'sacctmgr -nP show assoc' "$out"; then
    sed 's/^/    | /' "$out" >&2
    rm -f "$out"
    fail "policy: the refusal of overlay $overlay lacks the hint on listing valid combinations"
  fi
  rm -f "$out"
  pass "sbatch refuses overlay $overlay: $want${hint:+ (with the hpc-compose hint)}"
}

policy_expect_no_warning
policy_expect_no_warning debug-qos
# A cluster profile records no accounts, so only sbatch can tell.
policy_expect_no_warning unknown-account
pass "validate has nothing to warn about for the base spec, the debug QOS and an unknown account"
policy_expect_warning time-over-partition-limit "exceeds partition 'short' max_time"
policy_expect_warning misspelled-partition "did you mean 'short'?"
policy_expect_warning unknown-qos "x-slurm.qos='express' is not present in the cluster profile"
policy_expect_warning feature-not-in-partition "was not found in partition 'short' features"
policy_expect_warning gpu-on-cpu-partition "partition 'short' does not report GPU GRES"

policy_expect_rejection misspelled-partition "Invalid partition name specified" hint
policy_expect_rejection unknown-qos "Invalid qos specification" hint
policy_expect_rejection unknown-account "Invalid account or account/partition combination specified" hint
policy_expect_rejection feature-not-in-partition "Requested node configuration is not available"
policy_expect_rejection gpu-on-cpu-partition "Requested node configuration is not available"

# Accepted by sbatch, but never started: `debug` has to say why.
policy_submit time-over-partition-limit
policy_overtime_jobid="$DETACHED_JOBID"
expect_diagnosis "job $policy_overtime_jobid over the partition time limit" "$policy_rel/base.yaml" \
  "$policy_overtime_jobid" PENDING "exceeds the partition limit"
inctr scancel "$policy_overtime_jobid" >/dev/null 2>&1 \
  || fail "policy: could not cancel job $policy_overtime_jobid"
# The debug QOS runs one job per user: the second waits for the first.
policy_submit debug-qos DEVCLUSTER_POLICY_SECONDS=30
policy_first_debug_jobid="$DETACHED_JOBID"
policy_submit debug-qos
policy_second_debug_jobid="$DETACHED_JOBID"
expect_diagnosis "second debug-QOS job $policy_second_debug_jobid" "$policy_rel/base.yaml" \
  "$policy_second_debug_jobid" PENDING "a QOS limit is reached (pending reason: QOSMaxJobsPerUserLimit)"
inctr scancel "$policy_first_debug_jobid" "$policy_second_debug_jobid" >/dev/null 2>&1 \
  || fail "policy: could not cancel the debug-QOS jobs"

# The compute nodes are unprivileged containers and cannot load a login
# environment for a job; slurmd would exit trying. The submit filter
# (dev-cluster/job_submit.lua) refuses such a job instead.
filter_out="$(inctr sbatch --export=NONE --partition=short --output=/dev/null --wrap true 2>&1)" \
  && fail "policy: a job asking for a login environment was accepted: $filter_out"
grep -qF 'cannot load a login environment' <<<"$filter_out" \
  || fail "policy: the submit filter refused the job without its explanation: $filter_out"
pass "a job that asks for a login environment (--export=NONE) is refused at submission, with the reason"

# 4a. Array job: real --array fan-out + per-task accounting + status --array.
note "Array block"
array_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/array.yaml"
detach_submit "$array_rel"
array_base="$DETACHED_JOBID"
pass "array submitted via real sbatch (base job $array_base)"
array_ok=0
rows=""
for _ in $(seq 1 60); do
  rows="$(inctr sacct -j "$array_base" --array -n -X -P --format=JobIDRaw,State,ExitCode 2>/dev/null || true)"
  done_n="$(printf '%s\n' "$rows" | awk -F'|' '$2=="COMPLETED" && $3=="0:0" {c++} END {print c+0}')"
  if [[ "$done_n" -ge 4 ]]; then
    array_ok=1
    break
  fi
  sleep 2
done
if [[ "$array_ok" != 1 ]]; then
  printf '%s\n' "$rows" | sed 's/^/    | /' >&2
  fail "array: not all 4 task rows reached COMPLETED 0:0"
fi
pass "array: 4 task rows COMPLETED 0:0 via sacct --array"
status_out="$(inctr hpc-compose status -f "$array_rel" --job-id "$array_base" --array 2>&1)" \
  || fail "array: status --array failed"
# status renders an "Array tasks" section with the per-task rows merged from
# squeue/sacct --array and a counts line; tasks show as raw ids, not base_index.
if ! grep -q 'Array tasks' <<< "$status_out" \
  || ! grep -q 'COMPLETED=4' <<< "$status_out"; then
  printf '%s' "$status_out" | sed 's/^/    | /' >&2
  fail "array: status --array did not render the merged per-task section (COMPLETED=4)"
fi
pass "array: status --array renders the merged per-task section (COMPLETED=4)"

# 4b. Cancel a RUNNING job: real scancel -> CANCELLED (the 3rd terminal state).
note "Cancel block"
lr_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/long-running.yaml"
detach_submit "$lr_rel"
lr_jobid="$DETACHED_JOBID"
pass "long-running submitted (job $lr_jobid)"
running=0
for _ in $(seq 1 60); do
  if [[ "$(inctr squeue -j "$lr_jobid" -h -o '%T' 2>/dev/null | head -n1)" == "RUNNING" ]]; then
    running=1
    break
  fi
  sleep 1
done
[[ "$running" == 1 ]] || fail "cancel: job $lr_jobid never reached RUNNING"
pass "job $lr_jobid is RUNNING"
inctr hpc-compose cancel -f "$lr_rel" --job-id "$lr_jobid" --yes >/dev/null 2>&1 \
  || fail "cancel: command failed for job $lr_jobid"
wait_for_sacct_state "$lr_jobid" CANCELLED 30 \
  || fail "cancel: sacct did not report CANCELLED for job $lr_jobid"
pass "cancel: real scancel drove the job to CANCELLED"
# cancel stops the job while keeping tracked metadata for post-mortem inspection
# (`down` is the command that reaps tracked state).
# squeue lists the job as COMPLETING for a moment after accounting already says
# CANCELLED, and `status` reports that live state first, so poll.
cancel_status=""
for _ in $(seq 1 15); do
  cancel_status="$(inctr hpc-compose status -f "$lr_rel" --job-id "$lr_jobid" 2>&1)" \
    || fail "cancel: tracked record for job $lr_jobid was unexpectedly removed (status failed)"
  grep -q 'CANCELLED' <<< "$cancel_status" && break
  sleep 1
done
if ! grep -q 'CANCELLED' <<< "$cancel_status"; then
  printf '%s\n' "$cancel_status" | sed 's/^/    | /' >&2
  fail "cancel: status did not report CANCELLED for job $lr_jobid"
fi
pass "cancel: tracked state preserved for post-mortem inspection (status reports CANCELLED)"

# 4c. Scheduler inter-job dependency: afterok holds the consumer PENDING until
# the producer reaches a matching terminal state, proven by the squeue reason
# (best-effort window) and a consumer-start >= producer-end ordering check.
note "Scheduler dependency block"
prod_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/dep-producer.yaml"
cons_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/dep-consumer.yaml"
detach_submit "$prod_rel"
prod_jobid="$DETACHED_JOBID"
pass "producer submitted (job $prod_jobid)"
# Consumer's afterok dependency on the producer, injected via the process env.
cons_out="$(mktemp)"
if ! inctr env PRODUCER_JOB="$prod_jobid" hpc-compose up -f "$cons_rel" --detach >"$cons_out" 2>&1; then
  sed 's/^/    | /' "$cons_out" >&2
  rm -f "$cons_out"
  fail "consumer up --detach failed"
fi
cons_jobid="$(grep -oE 'Submitted batch job [0-9]+' "$cons_out" | head -n1 | grep -oE '[0-9]+')"
rm -f "$cons_out"
[[ -n "$cons_jobid" ]] || fail "dep: could not parse consumer job id"
detached_jobids+=("$cons_jobid")
pass "consumer submitted (job $cons_jobid, afterok:$prod_jobid)"
held=0
for _ in $(seq 1 10); do
  if grep -qi 'Dependency' < <(inctr squeue -j "$cons_jobid" -h -o '%r' 2>/dev/null); then
    held=1
    break
  fi
  [[ "$(inctr sacct -j "$cons_jobid" -n -P -X --format=State 2>/dev/null | head -n1 | awk '{print $1}')" == "COMPLETED" ]] && break
  sleep 1
done
if [[ "$held" == 1 ]]; then
  pass "dep: consumer held PENDING with reason Dependency"
else
  note "  (did not catch the Dependency hold window; relying on the ordering check)"
fi
wait_for_sacct_state "$prod_jobid" COMPLETED 60 || fail "dep: producer did not COMPLETE"
wait_for_sacct_state "$cons_jobid" COMPLETED 60 || fail "dep: consumer did not COMPLETE"
prod_end="$(inctr sacct -j "$prod_jobid" -n -P -X --format=End 2>/dev/null | head -n1)"
cons_start="$(inctr sacct -j "$cons_jobid" -n -P -X --format=Start 2>/dev/null | head -n1)"
if [[ -n "$prod_end" && -n "$cons_start" && "$prod_end" != "Unknown" && "$cons_start" != "Unknown" ]]; then
  if [[ "$cons_start" < "$prod_end" ]]; then
    fail "dep: consumer started ($cons_start) before producer ended ($prod_end); afterok not enforced"
  fi
  pass "dep: consumer start ($cons_start) >= producer end ($prod_end); afterok ordering held"
else
  note "  (sacct Start/End unavailable; ordering check skipped)"
fi

# 4d. Resume host-dir: with resume enabled, $HPC_COMPOSE_RESUME_DIR under the
# host backend must be the real on-node path, not the unmounted container mount
# /hpc-compose/resume. The service asserts the dir is writable, so COMPLETED
# already proves it. --allow-resume-changes + a cleared dir keep it idempotent
# across harness re-runs (resume drift detection otherwise blocks a re-run).
note "Resume host-dir block"
resume_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/resume.yaml"
inctr rm -rf /var/cache/hpc-compose/resume/dev-cluster-resume >/dev/null 2>&1 || true
out="$(mktemp)"
if ! inctr hpc-compose up -f "$resume_rel" --allow-resume-changes --watch-mode line >"$out" 2>&1; then
  sed 's/^/    | /' "$out" >&2
  rm -f "$out"
  fail "resume up failed"
fi
grep -Eq 'final state:[[:space:]]+COMPLETED' "$out" \
  || { sed 's/^/    | /' "$out" >&2; fail "resume did not reach COMPLETED"; }
resume_jobid="$(grep -oE 'Submitted batch job [0-9]+' "$out" | head -n1 | grep -oE '[0-9]+')"
rm -f "$out"
resume_logs="$(inctr hpc-compose logs -f "$resume_rel" --job-id "$resume_jobid" 2>&1 || true)"
grep -qF 'wrote and read back checkpoint under the resume dir' <<< "$resume_logs" \
  || fail "resume service did not confirm a writable host resume dir for job $resume_jobid"
if grep -q 'HPC_COMPOSE_RESUME_DIR=/hpc-compose/resume' <<< "$resume_logs"; then
  fail "resume dir regressed to the unmounted container path under host backend"
fi
pass "resume: host resume dir is real + writable (not the /hpc-compose/resume mount)"

# 4e. Interactive allocation + run reuse: alloc opens a real salloc and exports
# HPC_COMPOSE_ALLOCATION; run service-mode reuses that allocation via srun rather
# than a fresh sbatch (unreachable by the unit fakes). Flags MUST precede the
# service positional, or trailing flags get swallowed into the command argv.
note "Alloc + run reuse block"
# The inner $HPC_COMPOSE_ALLOCATION must expand in the allocation, not here.
# shellcheck disable=SC2016
alloc_out="$(inctr hpc-compose alloc -f "$hello_rel" --skip-prepare --no-preflight -- /bin/sh -c 'echo "alloc-env=$HPC_COMPOSE_ALLOCATION"' 2>&1)" \
  || { printf '%s\n' "$alloc_out" | sed 's/^/    | /' >&2; fail "alloc failed"; }
grep -qE 'alloc-env=[0-9]+' <<< "$alloc_out" \
  || { printf '%s\n' "$alloc_out" | sed 's/^/    | /' >&2; fail "alloc did not export HPC_COMPOSE_ALLOCATION"; }
pass "alloc granted + exported HPC_COMPOSE_ALLOCATION"
run_out="$(inctr hpc-compose run --skip-prepare --no-preflight -f "$hello_rel" app -- /bin/sh -c 'echo run-service-ok' 2>&1)" \
  || { printf '%s\n' "$run_out" | sed 's/^/    | /' >&2; fail "run service-mode failed"; }
grep -qF 'run-service-ok' <<< "$run_out" \
  || { printf '%s\n' "$run_out" | sed 's/^/    | /' >&2; fail "run service-mode produced no output"; }
pass "run service-mode executed a fresh srun job"
reuse_out="$(inctr hpc-compose alloc -f "$hello_rel" --skip-prepare --no-preflight -- bash -lc "hpc-compose run --skip-prepare --no-preflight -f $hello_rel app -- echo reuse-ok" 2>&1)" \
  || { printf '%s\n' "$reuse_out" | sed 's/^/    | /' >&2; fail "alloc+run reuse failed"; }
grep -Eq 'started in the active allocation|using active Slurm allocation' <<< "$reuse_out" \
  || { printf '%s\n' "$reuse_out" | sed 's/^/    | /' >&2; fail "run did not reuse the active allocation"; }
pass "run reuses the active allocation via srun (not a fresh sbatch)"

# 4f. watch TUI: drive the interactive crossterm UI under a pseudo-terminal
# (pty-run.py) against a live job. The job succeeds, so the TUI auto-exits
# (hold-on-exit defaults to failure); assert it ENTERED (1049h) and RESTORED
# (1049l) the alternate screen -- i.e. it did not leave the terminal dirty.
note "Watch TUI block (pty-driven alternate-screen UI)"
wt_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/watch-tui.yaml"
detach_submit "$wt_rel"
wt_jobid="$DETACHED_JOBID"
pass "watch-tui submitted (job $wt_jobid)"
wt_running=0
for _ in $(seq 1 30); do
  if [[ "$(inctr squeue -j "$wt_jobid" -h -o '%T' 2>/dev/null | head -n1)" == "RUNNING" ]]; then
    wt_running=1; break
  fi
  sleep 1
done
[[ "$wt_running" == 1 ]] || fail "watch-tui: job $wt_jobid never reached RUNNING"
wt_cap="/workspace/.tmp/devcluster-e2e/watch-tui.cap"
wt_status=0
inctr python3 /workspace/dev-cluster/pty-run.py --timeout 60 --out "$wt_cap" -- \
  hpc-compose watch --job-id "$wt_jobid" -f "$wt_rel" --watch-mode tui || wt_status=$?
[[ "$wt_status" == 0 ]] || fail "watch TUI did not exit cleanly under a pty (exit $wt_status)"
inctr grep -q '1049h' "$wt_cap" || fail "watch TUI never entered the alternate screen"
inctr grep -q '1049l' "$wt_cap" \
  || fail "watch TUI did not restore the alternate screen (terminal left dirty)"
inctr grep -q 'COMPLETED' "$wt_cap" || fail "watch TUI did not render the terminal job state"
inctr rm -f "$wt_cap" >/dev/null 2>&1 || true
pass "watch TUI entered + restored the alternate screen and tracked to COMPLETED"

# 4i. Test (smoke command): `test --submit` runs a short Slurm job and passes only
# when every service launched and completed successfully. Prove both verdicts: a
# healthy spec passes (exit 0, "smoke test passed"), a broken spec fails (nonzero
# exit, "smoke test failed"). --local is unavailable here (it needs a Linux
# local runtime backend on the host; the dev cluster is host-backend only), so
# this uses the real-sbatch --submit path.
note "Test (smoke command) block"
tp_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/test-pass.yaml"
tf_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/test-fail.yaml"
tp_out="$(mktemp)"
if ! inctr hpc-compose test --submit -f "$tp_rel" --skip-prepare --no-preflight >"$tp_out" 2>&1; then
  sed 's/^/    | /' "$tp_out" >&2; rm -f "$tp_out"; fail "test --submit (passing spec) exited nonzero"
fi
grep -q 'smoke test passed' "$tp_out" \
  || { sed 's/^/    | /' "$tp_out" >&2; rm -f "$tp_out"; fail "test did not report a passing smoke test"; }
# `test` consumes the sbatch stdout internally and reports the id in its own
# verdict line ("smoke test passed: <id>"). `|| true` keeps a miss from tripping
# set -e; the conditional sacct check below only runs when an id was parsed.
tp_jobid="$(grep -oE 'smoke test passed: [0-9]+' "$tp_out" | head -n1 | grep -oE '[0-9]+' || true)"
rm -f "$tp_out"
pass "test --submit passed a healthy smoke spec (smoke test passed)"
if [[ -n "$tp_jobid" ]]; then
  wait_for_sacct_state "$tp_jobid" COMPLETED 30 \
    || fail "test: sacct did not report COMPLETED for the passing smoke job $tp_jobid"
  pass "test: sacct confirms the passing smoke job COMPLETED (job $tp_jobid)"
fi
tf_out="$(mktemp)"
tf_status=0
inctr hpc-compose test --submit -f "$tf_rel" --skip-prepare --no-preflight >"$tf_out" 2>&1 || tf_status=$?
[[ "$tf_status" != 0 ]] \
  || { sed 's/^/    | /' "$tf_out" >&2; rm -f "$tf_out"; fail "test --submit (failing spec) unexpectedly exited 0"; }
grep -q 'smoke test failed' "$tf_out" \
  || { sed 's/^/    | /' "$tf_out" >&2; rm -f "$tf_out"; fail "test did not report a failing smoke test"; }
rm -f "$tf_out"
pass "test --submit failed a broken smoke spec (nonzero exit + smoke test failed)"

# 4k. Down: the tracked-teardown path. Up a long job, `down --job-id --yes`, and
# assert the real scancel drove sacct to CANCELLED AND the tracked runtime state
# was reaped (status by id no longer resolves) -- the lifecycle path `up`/`cancel`
# alone never exercises via `down`.
note "Down block (up a job, down it, assert reaped)"
down_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/down.yaml"
detach_submit "$down_rel"
down_jobid="$DETACHED_JOBID"
pass "down target submitted (job $down_jobid)"
down_running=0
for _ in $(seq 1 60); do
  if [[ "$(inctr squeue -j "$down_jobid" -h -o '%T' 2>/dev/null | head -n1)" == "RUNNING" ]]; then
    down_running=1; break
  fi
  sleep 1
done
[[ "$down_running" == 1 ]] || fail "down: job $down_jobid never reached RUNNING"
pass "down: job $down_jobid is RUNNING"
inctr hpc-compose down -f "$down_rel" --job-id "$down_jobid" --yes >/dev/null 2>&1 \
  || fail "down: command failed for job $down_jobid"
wait_for_sacct_state "$down_jobid" CANCELLED 30 \
  || fail "down: sacct did not report CANCELLED for job $down_jobid"
pass "down: real scancel drove the job to CANCELLED"
# down also reaps tracked state: a follow-up status by that id must now fail.
if inctr hpc-compose status -f "$down_rel" --job-id "$down_jobid" >/dev/null 2>&1; then
  fail "down: tracked record for job $down_jobid still resolvable (state not reaped)"
fi
pass "down: tracked state reaped (status by id no longer resolves)"

# 4l. Live Slurm control: restart a service in-place via <job-root>/control/restart/
# and stop the job via `down --graceful`, asserting artifacts collect + auto-export
# and sacct finishes COMPLETED (not CANCELLED) without scancel.
note "Live Slurm control block (service restart + down --graceful)"
gc_rel="/workspace/.tmp/devcluster-e2e/specs/_extra/graceful-control.yaml"
detach_submit "$gc_rel"
gc_jobid="$DETACHED_JOBID"
pass "graceful-control submitted (job $gc_jobid)"
# Resolve the tracked runtime root from status JSON; for host backend without
# resume, $HPC_COMPOSE_JOB_DIR == $JOB_ROOT directly.
gc_job_root="$(tracked_job_root "$gc_rel" "$gc_jobid")" \
  || fail "could not resolve tracked job root for graceful-control job $gc_jobid"
gc_launches="$gc_job_root/launches.log"
gc_launch_count() {
  # "$1" is the inner shell's positional parameter, expanded in the container.
  # shellcheck disable=SC2016
  inctr sh -c '{ wc -l < "$1"; } 2>/dev/null || echo 0' _ "$gc_launches" | tr -d '[:space:]'
}
gc_started=0
for _ in $(seq 1 60); do
  if [[ "$(gc_launch_count)" -ge 1 ]]; then
    gc_started=1; break
  fi
  sleep 1
done
[[ "$gc_started" == 1 ]] || fail "graceful-control: worker never started for job $gc_jobid"
pass "graceful-control: worker running (initial launch recorded)"

# Trigger an in-allocation service restart atomically via the file-based control protocol.
inctr bash -lc "mkdir -p '$gc_job_root/control/restart' && printf 'worker\n' > '$gc_job_root/control/restart/e2e.request.tmp' && mv '$gc_job_root/control/restart/e2e.request.tmp' '$gc_job_root/control/restart/e2e.request'" \
  || fail "graceful-control: failed to write restart request"
gc_restarted=0
for _ in $(seq 1 30); do
  if [[ "$(gc_launch_count)" -ge 2 ]] \
    && ! inctr test -f "$gc_job_root/control/restart/e2e.request"; then
    gc_restarted=1; break
  fi
  sleep 1
done
[[ "$gc_restarted" == 1 ]] || fail "graceful-control: worker never restarted inside job $gc_jobid"
pass "graceful-control: live service restart succeeded inside the running Slurm allocation"

# Stop gracefully so cleanup() collects + auto-exports artifacts before exit.
inctr hpc-compose down --graceful --yes -f "$gc_rel" --job-id "$gc_jobid" >/dev/null 2>&1 \
  || fail "graceful-control: down --graceful failed for job $gc_jobid"
wait_for_sacct_state "$gc_jobid" COMPLETED 30 \
  || fail "graceful-control: sacct did not report COMPLETED after down --graceful for job $gc_jobid"
gc_exported="/var/cache/hpc-compose/graceful-export/$gc_jobid/graceful.txt"
inctr grep -qF 'graceful-control-ok' "$gc_exported" \
  || fail "graceful-control: exported artifact missing at $gc_exported"
if inctr hpc-compose status -f "$gc_rel" --job-id "$gc_jobid" >/dev/null 2>&1; then
  fail "graceful-control: tracked record still resolvable after down --graceful"
fi
pass "graceful-control: down --graceful collected + exported artifacts, ended COMPLETED, and reaped state"

# 4-drills. Failure drills, part 2: terminal outcomes of the jobs from part 1.
note "Failure drills: outcomes (TIMEOUT, DEADLINE)"
wait_for_sacct_state "$walltime_jobid" TIMEOUT 210 \
  || fail "walltime drill: sacct did not report TIMEOUT for job $walltime_jobid"
expect_diagnosis "walltime job $walltime_jobid" "$walltime_rel" "$walltime_jobid" TIMEOUT "walltime limit"
walltime_log="$(inctr hpc-compose logs -f "$walltime_rel" --job-id "$walltime_jobid" --service app 2>&1 || true)"
grep -q 'early warning (USR1) received' <<< "$walltime_log" \
  || { printf '%s\n' "$walltime_log" | sed 's/^/    | /' >&2; fail "walltime drill: the service never logged the USR1 early warning"; }
pass "walltime drill: the service received the USR1 early warning before the limit"
# Never released, so it could not finish before its deadline and never started.
wait_for_sacct_state "$deadline_jobid" DEADLINE 90 \
  || fail "deadline drill: sacct did not report DEADLINE for job $deadline_jobid"
expect_diagnosis "deadline job $deadline_jobid" "$deadline_rel" "$deadline_jobid" DEADLINE "scheduling deadline"

note "All dev-cluster end-to-end checks passed"
# Artifact cleanup and any requested teardown run in the EXIT trap (`finish`).
