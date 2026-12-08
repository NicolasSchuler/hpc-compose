#!/usr/bin/env bash
# Shared runner for opt-in in-container local dev-cluster cases.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
container="hpc-compose-devcluster"
case_name="${1:-}"
case "$case_name" in
  preemption|fs-probes|node-failure|partition-preemption) ;;
  *) printf 'usage: %s {preemption|fs-probes|node-failure|partition-preemption}\n' "$0" >&2; exit 2 ;;
esac

run_id="$(date +%s)-$$"
case_id="${case_name//[^a-zA-Z0-9]/-}-$run_id"
host_case_dir="$repo_root/.tmp/devcluster-cases/$case_id"
# On storage every node sees (the shared cache volume), as a job's submit
# directory must be. Not the mounted project tree: a case's job state has no
# business in the checkout.
container_case_dir="/var/cache/hpc-compose/devcluster-cases/$case_id"
case "$case_name" in
  partition-preemption)
    resume_dir="/var/cache/hpc-compose/resume/devcluster-partition-preempt-$case_id"
    ;;
  *)
    resume_dir="/var/cache/hpc-compose/resume/devcluster-preempt-$case_id"
    ;;
esac
mkdir -p "$host_case_dir"

red='\033[31m'; green='\033[32m'; bold='\033[1m'; reset='\033[0m'
note() { printf '%b==>%b %s\n' "$bold" "$reset" "$*"; }
pass() { printf '  %bok%b   %s\n' "$green" "$reset" "$*"; }
fail() { printf '  %bFAIL%b %s\n' "$red" "$reset" "$*" >&2; exit 1; }

# shellcheck source=scripts/devcluster_engine.sh
source "$repo_root/scripts/devcluster_engine.sh"
devcluster_detect_engine || fail "no container engine with compose support"
engine="$DEVCLUSTER_ENGINE"
# Both run on the login node as the cluster user.
inctr() { "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" "$container" "$@"; }
inctr_at() {
  local workdir="$1"
  shift
  "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" --workdir "$workdir" "$container" "$@"
}

boot_cluster() {
  # `compose up --build` is cache-backed and reuses an unchanged running
  # container, while still recreating it when the binary or cluster config
  # changed. An explicit DEVCLUSTER_SKIP_BUILD=1 remains available to callers.
  "$repo_root/scripts/devcluster.sh" up >/dev/null
}

container_ready=0
case_ok=0
# Compute-node container the node-failure case stopped and has not restarted.
stopped_node_container=""
baseline_jobs="$host_case_dir/baseline-jobs.txt"

collect_diagnostics() {
  [[ "$container_ready" == 1 ]] || return 0
  inctr sinfo -a >"$host_case_dir/sinfo.txt" 2>&1 || true
  inctr squeue -a -o '%.18i %.12j %.10T %.20R' >"$host_case_dir/squeue.txt" 2>&1 || true
  inctr sacct -S now-1hour -X -P --format=JobIDRaw,JobName,State,ExitCode,Start,End \
    >"$host_case_dir/sacct.txt" 2>&1 || true
  "$engine" logs "$container" >"$host_case_dir/container.log" 2>&1 || true
  if inctr test -d "$container_case_dir"; then
    inctr tar -C "$container_case_dir" -czf - . >"$host_case_dir/runtime.tar.gz" 2>/dev/null || true
  fi
  if inctr test -d "$resume_dir"; then
    inctr tar -C "$resume_dir" -czf - . >"$host_case_dir/resume.tar.gz" 2>/dev/null || true
  fi
}

cancel_case_jobs() {
  [[ "$container_ready" == 1 ]] || return 0
  [[ -f "$baseline_jobs" ]] || return 0
  local current job_id
  current="$(inctr squeue -h -o '%A' 2>/dev/null | sort -u || true)"
  while IFS= read -r job_id; do
    [[ -n "$job_id" ]] || continue
    if ! grep -qxF "$job_id" "$baseline_jobs" 2>/dev/null; then
      inctr scancel "$job_id" >/dev/null 2>&1 || true
    fi
  done <<< "$current"
}

finish() {
  local status=$?
  if [[ -n "$stopped_node_container" ]]; then
    "$engine" start "$stopped_node_container" >/dev/null 2>&1 || true
  fi
  if [[ "$case_ok" == 1 ]]; then
    cancel_case_jobs
    inctr rm -rf "$resume_dir" >/dev/null 2>&1 || true
    inctr rm -rf "$container_case_dir" >/dev/null 2>&1 || true
    rm -rf "$host_case_dir" 2>/dev/null || true
  else
    collect_diagnostics
    cancel_case_jobs
    inctr rm -rf "$resume_dir" >/dev/null 2>&1 || true
    note "Failure diagnostics preserved at $host_case_dir"
    note "Container-side case state preserved at $container_case_dir"
  fi
  if [[ "${DEVCLUSTER_E2E_DOWN:-0}" == "1" ]]; then
    note "Tearing the cluster down"
    "$repo_root/scripts/devcluster.sh" down >/dev/null || true
  fi
  return "$status"
}

wait_for_sacct_state() {
  local job_id="$1" want="$2" attempts="${3:-30}" state
  for _ in $(seq 1 "$attempts"); do
    state="$(inctr sacct -j "$job_id" -n -P -X --format=State 2>/dev/null | head -n1 | awk '{print $1}')"
    [[ "$state" == "$want" ]] && return 0
    sleep 1
  done
  return 1
}

slurm_next_job_id() {
  inctr scontrol show config 2>/dev/null \
    | awk '$1 == "NEXT_JOB_ID" { value=$3 } END { print value }'
}

stage_spec() {
  local name="$1"
  inctr rm -rf "$container_case_dir" >/dev/null 2>&1 || true
  inctr mkdir -p "$container_case_dir"
  inctr cp "/workspace/dev-cluster/specs/_local/$name.yaml" "$container_case_dir/compose.yaml"
}

run_preemption() {
  local result="$host_case_dir/result.json" stderr="$host_case_dir/stderr.log"
  local job_id logs row script_path checkpoint
  stage_spec preemption
  note "Running synthetic preemption/requeue case"
  if ! inctr_at "$container_case_dir" env DEVCLUSTER_CASE_ID="$case_id" hpc-compose test --preemption \
    -f "$container_case_dir/compose.yaml" \
    --skip-prepare --no-preflight --preemption-grace 2s \
    --time 00:02:00 --timeout 90s --format json >"$result" 2>"$stderr"; then
    sed 's/^/    | /' "$stderr" >&2
    fail "test --preemption exited non-zero"
  fi
  python3 "$repo_root/scripts/devcluster_case_assert.py" preemption "$result" \
    || { sed 's/^/    | /' "$result" >&2; fail "preemption JSON contract failed"; }
  job_id="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["job_id"])' "$result")"
  [[ -n "$job_id" ]] || fail "preemption result did not include a job id"
  wait_for_sacct_state "$job_id" COMPLETED 30 \
    || fail "sacct did not report COMPLETED for preemption job $job_id"
  row="$(inctr sacct -j "$job_id" -n -P -X --format=State,ExitCode 2>/dev/null | head -n1)"
  [[ "$row" == COMPLETED\|0:0* ]] || fail "unexpected sacct row for preemption job $job_id: $row"
  checkpoint="$(inctr cat "$resume_dir/preemption.checkpoint" 2>/dev/null || true)"
  [[ "$checkpoint" == "signal=USR1 attempt=0" ]] \
    || fail "signal checkpoint had unexpected contents: $checkpoint"
  script_path="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["script_path"])' "$result")"
  inctr grep -q '^#SBATCH --requeue$' "$script_path" \
    || fail "rendered preemption script is missing #SBATCH --requeue"
  inctr grep -q '^#SBATCH --signal=USR1@30$' "$script_path" \
    || fail "rendered preemption script is missing the step-targeted USR1 directive"
  logs="$(inctr hpc-compose logs -f "$container_case_dir/compose.yaml" --job-id "$job_id" 2>&1 || true)"
  grep -q 'devcluster-preemption-resumed' <<< "$logs" \
    || fail "resumed attempt did not confirm checkpoint recovery"
  pass "USR1 checkpoint, requeue, resumed attempt, assertions, and sacct all passed (job $job_id)"
}

run_fs_probes() {
  local result="$host_case_dir/result.json" stderr="$host_case_dir/stderr.log"
  local row rows probe_job_id accounted_job_id next_job_after
  local probes_before="$host_case_dir/probes-before.txt"
  local probes_after="$host_case_dir/probes-after.txt"
  stage_spec fs-probes
  probe_job_id="$(slurm_next_job_id)"
  [[ "$probe_job_id" =~ ^[0-9]+$ ]] \
    || fail "could not read Slurm NEXT_JOB_ID before filesystem probe"
  inctr find /var/cache/hpc-compose -maxdepth 1 -name '.hpc-compose-fs-probe-*' -print \
    | sort >"$probes_before"
  note "Running active shared-filesystem probe"
  if ! inctr_at "$container_case_dir" hpc-compose preflight \
    -f "$container_case_dir/compose.yaml" \
    --fs-probes --format json >"$result" 2>"$stderr"; then
    sed 's/^/    | /' "$stderr" >&2
    fail "preflight --fs-probes exited non-zero"
  fi
  python3 "$repo_root/scripts/devcluster_case_assert.py" fs-probes "$result" \
    || { sed 's/^/    | /' "$result" >&2; fail "filesystem-probe JSON contract failed"; }

  row=""
  for _ in $(seq 1 20); do
    rows="$(inctr sacct -n -X -P --format=JobIDRaw,JobName,State,ExitCode 2>/dev/null || true)"
    row="$(printf '%s\n' "$rows" | awk -F'|' -v job_id="$probe_job_id" \
      '$1 == job_id && $2 == "hpc-compose-fs-probe" { print; exit }')"
    [[ -n "$row" ]] && break
    sleep 1
  done
  [[ -n "$row" ]] || fail "no accounting row appeared for filesystem probe job $probe_job_id"
  IFS='|' read -r accounted_job_id _job_name probe_state probe_exit <<< "$row"
  [[ "$accounted_job_id" == "$probe_job_id" ]] \
    || fail "filesystem probe accounting resolved job $accounted_job_id, expected $probe_job_id"
  [[ "$probe_state" == "COMPLETED" && "$probe_exit" == "0:0" ]] \
    || fail "filesystem probe job $probe_job_id ended as $probe_state/$probe_exit"
  next_job_after="$(slurm_next_job_id)"
  [[ "$next_job_after" =~ ^[0-9]+$ ]] \
    || fail "could not read Slurm NEXT_JOB_ID after filesystem probe"
  (( next_job_after == probe_job_id + 1 )) \
    || fail "filesystem probe used an unexpected allocation range ($probe_job_id -> $next_job_after)"
  inctr find /var/cache/hpc-compose -maxdepth 1 -name '.hpc-compose-fs-probe-*' -print \
    | sort >"$probes_after"
  cmp -s "$probes_before" "$probes_after" \
    || fail "successful filesystem probe left a new probe directory behind"
  pass "sbatch --wait visibility, reverse visibility, rename, headroom, and cleanup passed (job $probe_job_id)"
}

# Polls until every listed node reports the wanted state, e.g. `idle`.
wait_for_node_state() {
  local want="$1" attempts="$2" states=""
  for _ in $(seq 1 "$attempts"); do
    states="$(inctr sinfo -h -N -o '%T' 2>/dev/null | sort -u | tr '\n' ' ')"
    [[ "$states" == "$want " ]] && return 0
    sleep 1
  done
  printf 'node states: %s\n' "${states:-scheduler not answering}" >&2
  return 1
}

run_node_failure() {
  local out="$host_case_dir/up.log" diagnosis="$host_case_dir/debug.json"
  local job_id node="" node_state
  stage_spec node-failure
  note "Running node-failure case"
  if ! inctr_at "$container_case_dir" hpc-compose up -f compose.yaml --detach >"$out" 2>&1; then
    sed 's/^/    | /' "$out" >&2
    fail "up --detach failed"
  fi
  job_id="$(grep -oE 'Submitted batch job [0-9]+' "$out" | head -n1 | grep -oE '[0-9]+' || true)"
  [[ -n "$job_id" ]] || fail "could not parse the job id"
  for _ in $(seq 1 60); do
    node="$(inctr squeue -h -j "$job_id" -t RUNNING -o '%B' 2>/dev/null | head -n1)"
    [[ -n "$node" ]] && break
    sleep 1
  done
  [[ "$node" == "node1" || "$node" == "node2" ]] \
    || fail "job $job_id is not running on a compute node (got '${node:-nothing}')"
  pass "job $job_id is running on $node"

  # Take the whole node away, as a crash or a power loss would.
  "$engine" stop -t 1 "$container-$node" >/dev/null \
    || fail "could not stop the container of $node"
  stopped_node_container="$container-$node"
  pass "stopped compute node $node"
  wait_for_sacct_state "$job_id" NODE_FAIL 120 \
    || fail "sacct did not report NODE_FAIL for job $job_id"
  node_state="$(inctr sinfo -h -N -n "$node" -o '%T' 2>/dev/null | head -n1)"
  [[ "$node_state" == down* ]] || fail "expected $node to be down, sinfo says '$node_state'"
  pass "Slurm marked $node down and ended job $job_id as NODE_FAIL"

  inctr_at "$container_case_dir" hpc-compose debug -f compose.yaml --job-id "$job_id" \
    --format json >"$diagnosis" 2>"$host_case_dir/debug.stderr" \
    || { sed 's/^/    | /' "$host_case_dir/debug.stderr" >&2; fail "debug --format json failed"; }
  python3 - "$diagnosis" <<'PY' || fail "debug did not diagnose the node failure"
import json, sys
summary = json.load(open(sys.argv[1]))["summary"]
state, cause = summary.get("scheduler_state"), summary.get("likely_cause") or ""
if state != "NODE_FAIL" or "a node failed" not in cause:
    sys.exit(f"unexpected diagnosis: state={state!r} likely_cause={cause!r}")
PY
  pass "debug diagnoses NODE_FAIL as a node failure, not a job error"

  "$engine" start "$container-$node" >/dev/null || fail "could not restart the container of $node"
  stopped_node_container=""
  wait_for_node_state idle 90 || fail "$node did not return to service after its restart"
  pass "$node registered again and returned to service on its own"
}

run_partition_preemption() {
  local out="$host_case_dir/up.log" preemptor_out="$host_case_dir/preemptor-up.log"
  local status_json="$host_case_dir/status.json"
  local checkpoint_dir="$resume_dir"
  local job_id preemptor_id attempts="" logs="" armed=0
  stage_spec partition-preemption
  # The job that preempts: the base spec of the site-policy drills, which asks
  # for one CPU in `short`. In a directory of its own, as a separate project.
  inctr mkdir -p "$container_case_dir/preemptor"
  inctr cp /workspace/dev-cluster/specs/_policy/base.yaml "$container_case_dir/preemptor/compose.yaml"
  note "Running partition-preemption case"

  if ! inctr_at "$container_case_dir" env DEVCLUSTER_CASE_ID="$case_id" \
    hpc-compose up -f compose.yaml --detach >"$out" 2>&1; then
    sed 's/^/    | /' "$out" >&2
    fail "up --detach failed for the scavenger job"
  fi
  job_id="$(grep -oE 'Submitted batch job [0-9]+' "$out" | head -n1 | grep -oE '[0-9]+' || true)"
  [[ -n "$job_id" ]] || fail "could not parse the scavenger job id"
  # Wait for the service itself: only then is its USR1 handler installed.
  for _ in $(seq 1 60); do
    logs="$(inctr_at "$container_case_dir" hpc-compose logs -f compose.yaml --job-id "$job_id" 2>/dev/null || true)"
    if grep -q 'attempt 0 running until preempted' <<<"$logs"; then
      armed=1
      break
    fi
    sleep 1
  done
  [[ "$armed" == 1 ]] || fail "scavenger job $job_id did not start its first attempt"
  pass "scavenger job $job_id holds every CPU of node1"

  if ! inctr_at "$container_case_dir/preemptor" hpc-compose up -f compose.yaml --detach \
    >"$preemptor_out" 2>&1; then
    sed 's/^/    | /' "$preemptor_out" >&2
    fail "up --detach failed for the job in the short partition"
  fi
  preemptor_id="$(grep -oE 'Submitted batch job [0-9]+' "$preemptor_out" | head -n1 | grep -oE '[0-9]+' || true)"
  [[ -n "$preemptor_id" ]] || fail "could not parse the job id of the job in the short partition"
  # GraceTime, then Slurm's kill and scheduling intervals: about 40 seconds.
  wait_for_sacct_state "$preemptor_id" COMPLETED 120 \
    || fail "job $preemptor_id in the short partition did not get node1 and complete"
  pass "job $preemptor_id in the short partition took node1 and completed"

  # Requeue delay plus a scheduling pass per attempt. Slurm 25.11 requeues the
  # first resumed attempt once more when it ends, so expect two.
  wait_for_sacct_state "$job_id" COMPLETED 240 \
    || fail "scavenger job $job_id did not complete after its preemption"
  attempts="$(inctr sacct -j "$job_id" -n -P -X -D --format=State 2>/dev/null | tr '\n' ' ')"
  [[ "$attempts" == *PREEMPTED* ]] \
    || fail "sacct shows no preempted attempt for job $job_id: $attempts"
  pass "Slurm preempted and requeued job $job_id (attempts: ${attempts% })"

  [[ "$(inctr cat "$checkpoint_dir/partition-preemption.checkpoint" 2>/dev/null || true)" == "checkpoint-of-attempt-0" ]] \
    || fail "the first attempt left no checkpoint in $checkpoint_dir"
  logs="$(inctr_at "$container_case_dir" hpc-compose logs -f compose.yaml --job-id "$job_id" 2>&1 || true)"
  grep -q 'resumed from checkpoint-of-attempt-0' <<<"$logs" \
    || { printf '%s\n' "$logs" | sed 's/^/    | /' >&2; fail "the resumed attempt did not find the checkpoint"; }
  pass "the USR1 sent at preemption produced a checkpoint, and the resumed attempt used it"

  inctr_at "$container_case_dir" hpc-compose status -f compose.yaml --job-id "$job_id" \
    --format json >"$status_json" 2>"$host_case_dir/status.stderr" \
    || { sed 's/^/    | /' "$host_case_dir/status.stderr" >&2; fail "status --format json failed"; }
  python3 - "$status_json" <<'PY' || fail "status does not report a resumed, completed job"
import json, sys
status = json.load(open(sys.argv[1]))
attempt, is_resume = status.get("attempt"), status.get("is_resume")
state = (status.get("scheduler") or {}).get("state")
if not (isinstance(attempt, int) and attempt >= 1 and is_resume is True and state == "COMPLETED"):
    sys.exit(f"unexpected status: attempt={attempt!r} is_resume={is_resume!r} state={state!r}")
PY
  pass "status reports the job as COMPLETED on a resumed attempt"
}

note "Booting the dev cluster"
boot_cluster
container_ready=1
trap finish EXIT

wait_for_node_state idle 90 || fail "the compute nodes did not reach idle"
pass "compute nodes are idle"
inctr squeue -h -o '%A' 2>/dev/null | sort -u >"$baseline_jobs" || true

case "$case_name" in
  preemption) run_preemption ;;
  fs-probes) run_fs_probes ;;
  node-failure) run_node_failure ;;
  partition-preemption) run_partition_preemption ;;
esac

case_ok=1
note "Local dev-cluster case '$case_name' passed"
