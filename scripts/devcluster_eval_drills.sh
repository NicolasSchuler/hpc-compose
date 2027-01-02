#!/usr/bin/env bash
# Opt-in live dev-cluster evaluation fault-injection & lifecycle drills.
#
# Exercises analytic simulated-GPU load-transition blackouts, 1-of-2-node GPU
# collector outages (proving watchdog false-positive suppression), Slurm
# walltime TIMEOUT reconciliation, multi-service lifecycle recovery
# (`complete_on`, live in-place `restart`, and `cancel --graceful`), and
# declarative semantic phases with conservation checks.
#
# Run via:
#   just dev-cluster-case eval-drills
# Or directly with repetitions and structured JSON output:
#   scripts/devcluster_eval_drills.sh --reps 3 --out /tmp/drills.json
# Or select one drill:
#   scripts/devcluster_eval_drills.sh --drill load-blackout --reps 2 --out /tmp/d1.json
#   DEVCLUSTER_EVAL_DRILL=load-blackout just dev-cluster-case eval-drills
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: scripts/devcluster_eval_drills.sh [OPTIONS]

Options:
  --reps N        Number of repetitions per drill (positive integer; default: ${DEVCLUSTER_REPS:-1})
  --out PATH      Optional path to write structured per-repetition JSON report atomically
  --drill NAME    Drill selector: all | load-blackout | multinode-watchdog |
                  walltime-kill | lifecycle-recovery | semantic-phases
                  (default: ${DEVCLUSTER_EVAL_DRILL:-all})
  -h, --help      Show this help message
EOF
}

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
container="hpc-compose-devcluster"
drill_select="${DEVCLUSTER_EVAL_DRILL:-all}"
reps="${DEVCLUSTER_REPS:-1}"
out_path=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --reps)
      [[ $# -ge 2 ]] || { printf 'error: --reps requires an argument\n' >&2; exit 2; }
      reps="$2"
      shift 2
      ;;
    --reps=*)
      reps="${1#*=}"
      shift
      ;;
    --out)
      [[ $# -ge 2 ]] || { printf 'error: --out requires an argument\n' >&2; exit 2; }
      out_path="$2"
      shift 2
      ;;
    --out=*)
      out_path="${1#*=}"
      shift
      ;;
    --drill)
      [[ $# -ge 2 ]] || { printf 'error: --drill requires an argument\n' >&2; exit 2; }
      drill_select="$2"
      shift 2
      ;;
    --drill=*)
      drill_select="${1#*=}"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      printf 'unknown option: %s\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if ! [[ "$reps" =~ ^[1-9][0-9]*$ ]]; then
  printf 'invalid --reps=%s (expected positive integer)\n' "$reps" >&2
  exit 2
fi

case "$drill_select" in
  all | load-blackout | multinode-watchdog | walltime-kill | lifecycle-recovery | semantic-phases) ;;
  *)
    printf 'unknown drill=%s (expected all|load-blackout|multinode-watchdog|walltime-kill|lifecycle-recovery|semantic-phases)\n' "$drill_select" >&2
    exit 2
    ;;
esac

run_id="$(date +%s)-$$"
host_case_dir="$repo_root/.tmp/devcluster-eval-drills/$run_id"
container_case_dir="/var/cache/hpc-compose/devcluster-eval-drills/$run_id"
mkdir -p "$host_case_dir"

red='\033[31m'; green='\033[32m'; bold='\033[1m'; reset='\033[0m'
note() { printf '%b==>%b %s\n' "$bold" "$reset" "$*"; }
pass() { printf '  %bok%b   %s\n' "$green" "$reset" "$*"; }
err_msg() { printf '  %bFAIL%b %s\n' "$red" "$reset" "$*" >&2; }
fail() { err_msg "$*"; exit 1; }

# shellcheck source=scripts/devcluster_engine.sh
# shellcheck disable=SC1091
source "$repo_root/scripts/devcluster_engine.sh"
devcluster_detect_engine || fail "no container engine with compose support"
engine="$DEVCLUSTER_ENGINE"
inctr() { "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" "$container" "$@"; }
inctr_at() {
  local workdir="$1"
  shift
  "$engine" exec "${DEVCLUSTER_USER_EXEC[@]}" --workdir "$workdir" "$container" "$@"
}

simgpu_switched=0
case_ok=0
overall_ok=1
submitted_jobs=()

record_submitted_job() {
  local job_id="${1:-}"
  [[ -n "$job_id" ]] || return 0
  submitted_jobs+=("$job_id")
}

cancel_submitted_jobs() {
  (( ${#submitted_jobs[@]} > 0 )) || return 0
  local job_id
  for job_id in "${submitted_jobs[@]}"; do
    [[ -n "$job_id" ]] || continue
    inctr scancel "$job_id" >/dev/null 2>&1 || true
  done
}

restore_default_simgpu() {
  if [[ "$simgpu_switched" == "1" ]]; then
    "$repo_root/scripts/devcluster.sh" simgpu default >/dev/null 2>&1 || true
    simgpu_switched=0
  fi
}

finish() {
  local status=$?
  cancel_submitted_jobs
  if [[ "$simgpu_switched" == "1" ]]; then
    note "Restoring default dev-cluster simgpu topology (node2 GPU only)"
    restore_default_simgpu
  fi
  if [[ "$case_ok" == "1" ]]; then
    inctr rm -rf "$container_case_dir" >/dev/null 2>&1 || true
    rm -rf "$host_case_dir" 2>/dev/null || true
  else
    note "Drill failure diagnostics preserved at $host_case_dir"
  fi
  if [[ "${DEVCLUSTER_E2E_DOWN:-0}" == "1" ]]; then
    "$repo_root/scripts/devcluster.sh" down >/dev/null 2>&1 || true
  fi
  return "$status"
}
trap finish EXIT

wait_for_job_state() {
  local job_id="$1" want="$2" attempts="${3:-45}" state
  for _ in $(seq 1 "$attempts"); do
    state="$(inctr sacct -j "$job_id" -n -P -X --format=State 2>/dev/null | head -n1 | awk '{print $1}')"
    [[ "$state" == "$want" ]] && return 0
    sleep 1
  done
  return 1
}

wait_for_running() {
  local job_id="$1" attempts="${2:-30}" state
  for _ in $(seq 1 "$attempts"); do
    state="$(inctr squeue -j "$job_id" -h -o '%T' 2>/dev/null | head -n1)"
    [[ "$state" == "RUNNING" ]] && return 0
    sleep 1
  done
  return 1
}

write_failed_rep() {
  local result_file="$1" rep="$2" job_id="$3" reason="$4"
  python3 "$repo_root/scripts/devcluster_case_assert.py" drill-write-failure \
    --out "$result_file" \
    --rep "$rep" \
    --job-id "$job_id" \
    --reason "$reason"
  err_msg "$reason"
  overall_ok=0
}

note "Booting dev-cluster for evaluation drills ($drill_select, reps=$reps)"
"$repo_root/scripts/devcluster.sh" up >/dev/null
inctr mkdir -p "$container_case_dir"
tool_version="$(inctr hpc-compose --version 2>/dev/null | head -n1 || echo "unknown")"
timestamp_utc="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# ---------------------------------------------------------------------------
# Drill 1: Analytic simulated-GPU load-transition blackout + paired baselines
# ---------------------------------------------------------------------------
run_load_blackout() {
  local rep="$1"
  local ddir="$container_case_dir/load-blackout/rep-$rep"
  local hdir="$host_case_dir/load-blackout/rep-$rep"
  local result_file="$hdir/rep_result.json"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir/fakebin"
  note "Drill 1 [rep $rep/$reps]: load-blackout (250W -> 25W transition inside hanging nvidia-smi blackout)"

  # PATH-shadowed nvidia-smi that hangs while $ddir/hang.flag exists.
  inctr bash -lc "cat > '$ddir/fakebin/nvidia-smi' <<'EOF'
#!/usr/bin/env bash
if [[ -f '$ddir/hang.flag' ]]; then
  exec sleep 30
fi
exec /usr/local/bin/nvidia-smi \"\$@\"
EOF
chmod +x '$ddir/fakebin/nvidia-smi'"

  inctr bash -lc "cat > '$ddir/compose.yaml' <<'EOF'
name: eval-load-blackout
runtime:
  backend: host
slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  gpus: 1
  time: '00:03:00'
  metrics:
    enabled: true
    interval: 2
    collectors: [gpu, cpu]
services:
  worker:
    image: unused
    command:
      - /bin/bash
      - -lc
      - |
        set -euo pipefail
        mkdir -p /run/simgpu/claims
        # Phase A: active 250W claim starts before the paired logger so initial samples are active.
        t_start=\$\$(date -u +%s.%N)
        echo '0 4096 90' > \"/run/simgpu/claims/\$\$\$\$\"
        # Paired manual nvidia-smi logger through the blackout-injected PATH (unaware of coverage.jsonl).
        (
          while :; do
            timeout 1 nvidia-smi --query-gpu=timestamp,index,uuid,utilization.gpu,power.draw --format=csv,noheader,nounits >> '$ddir/manual.csv' 2>/dev/null || true
            sleep 1
          done
        ) &
        logger_pid=\$\$!
        trap 'kill \$\$logger_pid 2>/dev/null || true; rm -f /run/simgpu/claims/\$\$\$\$ $ddir/hang.flag' EXIT
        sleep 4
        # Phase B: blackout begins while still active; claim ends late in blackout (6s active, 1s idle)
        touch '$ddir/hang.flag'
        sleep 6
        rm -f \"/run/simgpu/claims/\$\$\$\$\"
        t_claim_end=\$\$(date -u +%s.%N)
        sleep 1
        rm -f '$ddir/hang.flag'
        # Phase C: idle 25W post-blackout (4s)
        sleep 4
        t_end=\$\$(date -u +%s.%N)
        printf '%s %s %s\n' \"\$\$t_start\" \"\$\$t_claim_end\" \"\$\$t_end\" > '$ddir/schedule.txt'
EOF"

  local sub_out job_id=""
  if ! sub_out="$(inctr_at "$ddir" env PATH="$ddir/fakebin:/usr/local/bin:/usr/bin:/bin" HPC_COMPOSE_METRICS_TIMEOUT_SECONDS=1 \
    hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)"; then
    write_failed_rep "$result_file" "$rep" "" "load-blackout [rep $rep] up failed: $sub_out"
    return 0
  fi
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+' || true)"
  if [[ -z "$job_id" ]]; then
    write_failed_rep "$result_file" "$rep" "" "load-blackout [rep $rep]: could not parse job id from $sub_out"
    return 0
  fi
  record_submitted_job "$job_id"
  if ! wait_for_job_state "$job_id" COMPLETED 60; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] job $job_id did not COMPLETE"
    return 0
  fi

  if ! inctr_at "$ddir" hpc-compose stats -f "$ddir/compose.yaml" --job-id "$job_id" --summary --format json >"$hdir/stats.json"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] stats failed"
    return 0
  fi
  if ! inctr cat "$ddir/manual.csv" >"$hdir/manual.csv"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] manual.csv missing"
    return 0
  fi
  if ! inctr cat "$ddir/schedule.txt" >"$hdir/schedule.txt"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] schedule.txt missing"
    return 0
  fi
  if ! inctr cat "$ddir/.hpc-compose/$job_id/metrics/gpu.jsonl" >"$hdir/gpu.jsonl"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] gpu.jsonl missing"
    return 0
  fi

  if ! python3 "$repo_root/scripts/devcluster_case_assert.py" drill-analytic-truth \
    --manual-csv "$hdir/manual.csv" \
    --schedule "$hdir/schedule.txt" \
    --out "$hdir/truth.json"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] analytic truth computation failed"
    return 0
  fi

  if ! python3 "$repo_root/scripts/eval_baselines.py" compare \
    --manual-csv "$hdir/manual.csv" \
    --hpc-stats-json "$hdir/stats.json" \
    --truth-json "$hdir/truth.json" \
    --expected-interval 1 \
    --naive-tz utc \
    --out "$hdir/compare-manual.json"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] eval_baselines.py compare (manual.csv) failed"
    return 0
  fi

  if ! python3 "$repo_root/scripts/eval_baselines.py" compare \
    --gpu-jsonl "$hdir/gpu.jsonl" \
    --hpc-stats-json "$hdir/stats.json" \
    --truth-json "$hdir/truth.json" \
    --expected-interval 2 \
    --out "$hdir/compare.json"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "load-blackout [rep $rep] eval_baselines.py compare (gpu.jsonl) failed"
    return 0
  fi

  if ! python3 "$repo_root/scripts/devcluster_case_assert.py" drill-load-blackout \
    --compare "$hdir/compare.json" \
    --compare-manual "$hdir/compare-manual.json" \
    --rep "$rep" \
    --job-id "$job_id" \
    --out "$result_file"; then
    err_msg "load-blackout [rep $rep] assertions failed (job $job_id)"
    overall_ok=0
    return 0
  fi
  pass "load-blackout [rep $rep/$reps] verified degraded sampler_timeout, outage_excluded energy, and manual.csv/gpu.jsonl divergence (job $job_id)"
}

# ---------------------------------------------------------------------------
# Drill 2: 1-of-2-node GPU collector outage -> watchdog suppression
# ---------------------------------------------------------------------------
run_multinode_watchdog() {
  local rep="$1"
  local ddir="$container_case_dir/multinode-watchdog/rep-$rep"
  local hdir="$host_case_dir/multinode-watchdog/rep-$rep"
  local result_file="$hdir/rep_result.json"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir/fakebin"
  note "Drill 2 [rep $rep/$reps]: multinode-watchdog (2-node GPU job with node2 collector failure -> watchdog suppresses idle)"

  simgpu_switched=1
  if ! "$repo_root/scripts/devcluster.sh" simgpu all >/dev/null; then
    restore_default_simgpu
    write_failed_rep "$result_file" "$rep" "" "multinode-watchdog [rep $rep] failed to switch simgpu all"
    return 0
  fi

  # PATH-shadowed nvidia-smi that fails on node2 while succeeding on node1.
  inctr bash -lc "cat > '$ddir/fakebin/nvidia-smi' <<'EOF'
#!/usr/bin/env bash
if [[ \"\$(hostname)\" == *node2* ]]; then
  exit 1
fi
exec /usr/local/bin/nvidia-smi \"\$@\"
EOF
chmod +x '$ddir/fakebin/nvidia-smi'"

  inctr bash -lc "cat > '$ddir/compose.yaml' <<'EOF'
name: eval-multinode-watchdog
runtime:
  backend: host
slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 2
  gpus_per_node: 1
  time: '00:03:00'
  metrics:
    enabled: true
    interval: 2
    collectors: [gpu, cpu]
  watchdog:
    enabled: true
    action: warn
    grace_period: 1
    gpu:
      window: 4
      compute_below_pct: 10
services:
  idle_worker:
    image: unused
    command: ['/bin/bash', '-lc', 'sleep 10']
    slurm:
      placement:
        node_range: '0'
EOF"

  local sub_out job_id=""
  if ! sub_out="$(inctr_at "$ddir" env PATH="$ddir/fakebin:/usr/local/bin:/usr/bin:/bin" \
    hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)"; then
    restore_default_simgpu
    write_failed_rep "$result_file" "$rep" "" "multinode-watchdog [rep $rep] up failed: $sub_out"
    return 0
  fi
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+' || true)"
  if [[ -z "$job_id" ]]; then
    restore_default_simgpu
    write_failed_rep "$result_file" "$rep" "" "multinode-watchdog [rep $rep]: could not parse job id"
    return 0
  fi
  record_submitted_job "$job_id"
  if ! wait_for_job_state "$job_id" COMPLETED 60; then
    restore_default_simgpu
    write_failed_rep "$result_file" "$rep" "$job_id" "multinode-watchdog [rep $rep] job $job_id did not COMPLETE"
    return 0
  fi

  if ! inctr_at "$ddir" hpc-compose stats -f "$ddir/compose.yaml" --job-id "$job_id" --summary --format json >"$hdir/stats.json"; then
    restore_default_simgpu
    write_failed_rep "$result_file" "$rep" "$job_id" "multinode-watchdog [rep $rep] stats failed"
    return 0
  fi

  restore_default_simgpu

  if ! python3 "$repo_root/scripts/devcluster_case_assert.py" drill-multinode-watchdog \
    --stats "$hdir/stats.json" \
    --rep "$rep" \
    --job-id "$job_id" \
    --out "$result_file"; then
    err_msg "multinode-watchdog [rep $rep] assertions failed (job $job_id)"
    overall_ok=0
    return 0
  fi
  pass "multinode-watchdog [rep $rep/$reps] suppressed unsafe allocation-wide GPU idle alert on 1/2-node coverage (job $job_id)"
}

# ---------------------------------------------------------------------------
# Drill 3: Slurm walltime kill (TIMEOUT) reconciliation
# ---------------------------------------------------------------------------
run_walltime_kill() {
  local rep="$1"
  local ddir="$container_case_dir/walltime-kill/rep-$rep"
  local hdir="$host_case_dir/walltime-kill/rep-$rep"
  local result_file="$hdir/rep_result.json"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir"
  note "Drill 3 [rep $rep/$reps]: walltime-kill (TIMEOUT reconciliation + status --verify)"

  inctr bash -lc "cat > '$ddir/compose.yaml' <<'EOF'
name: eval-walltime-kill
runtime:
  backend: host
slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  time: '00:01:00'
services:
  sleeper:
    image: unused
    command: ['/bin/bash', '-lc', 'sleep 300']
EOF"

  local sub_out job_id=""
  if ! sub_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)"; then
    write_failed_rep "$result_file" "$rep" "" "walltime-kill [rep $rep] up failed: $sub_out"
    return 0
  fi
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+' || true)"
  if [[ -z "$job_id" ]]; then
    write_failed_rep "$result_file" "$rep" "" "walltime-kill [rep $rep]: could not parse job id"
    return 0
  fi
  record_submitted_job "$job_id"
  if ! wait_for_running "$job_id" 30; then
    write_failed_rep "$result_file" "$rep" "$job_id" "walltime-kill [rep $rep] job $job_id never reached RUNNING"
    return 0
  fi

  # Wait up to 95s for the 1-minute walltime limit to expire in Slurm.
  if ! wait_for_job_state "$job_id" TIMEOUT 95; then
    write_failed_rep "$result_file" "$rep" "$job_id" "walltime-kill [rep $rep] job $job_id did not reach TIMEOUT"
    return 0
  fi
  inctr_at "$ddir" hpc-compose status -f "$ddir/compose.yaml" --job-id "$job_id" --verify --format json \
    >"$hdir/status.json" || true

  if ! python3 "$repo_root/scripts/devcluster_case_assert.py" drill-walltime-kill \
    --status "$hdir/status.json" \
    --rep "$rep" \
    --job-id "$job_id" \
    --out "$result_file"; then
    err_msg "walltime-kill [rep $rep] assertions failed (job $job_id)"
    overall_ok=0
    return 0
  fi
  pass "walltime-kill [rep $rep/$reps] reconciled TIMEOUT cleanly without stale active service state (job $job_id)"
}

# ---------------------------------------------------------------------------
# Drill 4: Multi-service lifecycle recovery (complete_on, restart, cancel --graceful)
# ---------------------------------------------------------------------------
run_lifecycle_recovery() {
  local rep="$1"
  local ddir="$container_case_dir/lifecycle-recovery/rep-$rep"
  local hdir="$host_case_dir/lifecycle-recovery/rep-$rep"
  local result_file="$hdir/rep_result.json"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir"
  note "Drill 4 [rep $rep/$reps]: lifecycle-recovery (complete_on + in-place restart + cancel --graceful)"

  # 4a + 4b: coupled server + driver with in-place restart of driver, then complete_on teardown.
  inctr bash -lc "cat > '$ddir/restart-compose.yaml' <<'EOF'
name: eval-lifecycle-restart
runtime:
  backend: host
slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  time: '00:03:00'
  complete_on: [driver]
services:
  server:
    image: unused
    command: ['/bin/bash', '-lc', 'echo server-ready; sleep 120']
    readiness:
      type: log
      pattern: 'server-ready'
      timeout: 30
  driver:
    image: unused
    depends_on:
      server:
        condition: service_healthy
    command:
      - /bin/bash
      - -lc
      - |
        set -euo pipefail
        if [[ -f '$ddir/driver-restarted.flag' ]]; then
          echo 'driver-second-pass-done'
          exit 0
        fi
        touch '$ddir/driver-first-pass.flag'
        sleep 60
EOF"

  local sub_out job_id=""
  if ! sub_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/restart-compose.yaml" --detach --skip-prepare --no-preflight 2>&1)"; then
    write_failed_rep "$result_file" "$rep" "" "lifecycle-recovery [rep $rep] restart up failed: $sub_out"
    return 0
  fi
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+' || true)"
  if [[ -z "$job_id" ]]; then
    write_failed_rep "$result_file" "$rep" "" "lifecycle-recovery [rep $rep]: could not parse restart job id"
    return 0
  fi
  record_submitted_job "$job_id"

  for _ in $(seq 1 30); do
    if inctr test -f "$ddir/driver-first-pass.flag"; then break; fi
    sleep 1
  done
  if ! inctr test -f "$ddir/driver-first-pass.flag"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep] driver never started first pass"
    return 0
  fi
  inctr touch "$ddir/driver-restarted.flag"
  if ! inctr_at "$ddir" hpc-compose restart -f "$ddir/restart-compose.yaml" --job-id "$job_id" driver >/dev/null; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep] in-place restart driver failed"
    return 0
  fi
  if ! wait_for_job_state "$job_id" COMPLETED 45; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep] job $job_id did not COMPLETE"
    return 0
  fi

  if ! inctr_at "$ddir" hpc-compose ps -f "$ddir/restart-compose.yaml" --job-id "$job_id" --format json >"$hdir/restart-ps.json"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep] ps failed"
    return 0
  fi

  # 4c: cancel --graceful salvages artifacts and preserves tracked metadata.
  inctr bash -lc "cat > '$ddir/graceful-compose.yaml' <<'EOF'
name: eval-graceful-cancel
runtime:
  backend: host
slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  time: '00:03:00'
  artifacts:
    export_dir: '$ddir/exported'
    paths:
      - /hpc-compose/job/partial.txt
services:
  worker:
    image: unused
    command: ['/bin/bash', '-lc', 'echo partial-output > \"\$\$HPC_COMPOSE_JOB_DIR/partial.txt\"; touch $ddir/graceful-ready.flag; sleep 120']
EOF"

  local g_out g_id=""
  if ! g_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/graceful-compose.yaml" --detach --skip-prepare --no-preflight 2>&1)"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep] graceful cancel up failed: $g_out"
    return 0
  fi
  g_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$g_out" | head -n1 | grep -oE '[0-9]+' || true)"
  if [[ -z "$g_id" ]]; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep]: could not parse graceful job id"
    return 0
  fi
  record_submitted_job "$g_id"
  for _ in $(seq 1 30); do
    if inctr test -f "$ddir/graceful-ready.flag"; then break; fi
    sleep 1
  done
  if ! inctr test -f "$ddir/graceful-ready.flag"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep] graceful worker never wrote partial output"
    return 0
  fi
  if ! inctr_at "$ddir" hpc-compose cancel -f "$ddir/graceful-compose.yaml" --job-id "$g_id" --graceful --yes >/dev/null; then
    write_failed_rep "$result_file" "$rep" "$job_id" "lifecycle-recovery [rep $rep] cancel --graceful failed"
    return 0
  fi

  local manifest_ok=0 partial_ok=0 status_ok=0 salvaged_bytes=0
  if inctr test -f "$ddir/.hpc-compose/$g_id/artifacts/manifest.json"; then
    manifest_ok=1
  fi
  if inctr test -f "$ddir/.hpc-compose/$g_id/artifacts/payload/partial.txt"; then
    partial_ok=1
    inctr cat "$ddir/.hpc-compose/$g_id/artifacts/payload/partial.txt" >"$hdir/partial.txt" || true
    salvaged_bytes="$(wc -c < "$hdir/partial.txt" | tr -d '[:space:]')"
  fi
  if inctr_at "$ddir" hpc-compose status -f "$ddir/graceful-compose.yaml" --job-id "$g_id" --format json >/dev/null; then
    status_ok=1
  fi

  if ! python3 "$repo_root/scripts/devcluster_case_assert.py" drill-lifecycle-recovery \
    --ps "$hdir/restart-ps.json" \
    --rep "$rep" \
    --job-id "$job_id" \
    --graceful-job-id "$g_id" \
    --manifest-ok "$manifest_ok" \
    --partial-ok "$partial_ok" \
    --status-ok "$status_ok" \
    --salvaged-bytes "$salvaged_bytes" \
    --out "$result_file"; then
    err_msg "lifecycle-recovery [rep $rep] assertions failed (jobs $job_id, $g_id)"
    overall_ok=0
    return 0
  fi
  pass "lifecycle-recovery [rep $rep/$reps] recovered driver with warm server, complete_on teardown, and graceful salvage (${salvaged_bytes} B) (jobs $job_id, $g_id)"
}

# ---------------------------------------------------------------------------
# Drill 5: Declarative semantic phases (service + marker + log) & --by-phase
# ---------------------------------------------------------------------------
run_semantic_phases() {
  local rep="$1"
  local ddir="$container_case_dir/semantic-phases/rep-$rep"
  local hdir="$host_case_dir/semantic-phases/rep-$rep"
  local result_file="$hdir/rep_result.json"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir"
  note "Drill 5 [rep $rep/$reps]: semantic-phases (slurm.phases service+marker+log on live Slurm + stats --by-phase conservation)"

  inctr bash -lc "cat > '$ddir/compose.yaml' <<'EOF'
name: eval-semantic-phases
runtime:
  backend: host
slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  gpus: 1
  time: '00:03:00'
  metrics:
    enabled: true
    interval: 2
    collectors: [gpu, cpu]
  phases:
    - name: warmup
      enter: { type: marker, service: worker }
      expect_idle: [gpu]
    - name: eval
      enter: { type: log, service: worker, pattern: '^eval: start' }
      exit: { type: log, service: worker, pattern: '^eval: done' }
services:
  worker:
    image: unused
    command:
      - /bin/bash
      - -lc
      - |
        set -euo pipefail
        printf '{\"phase\":\"warmup\",\"event\":\"enter\"}\n' >> \"\$\$HPC_COMPOSE_PHASE_FILE\"
        sleep 4
        echo 'eval: start'
        sleep 4
        echo 'eval: done'
EOF"

  local sub_out job_id=""
  if ! sub_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)"; then
    write_failed_rep "$result_file" "$rep" "" "semantic-phases [rep $rep] up failed: $sub_out"
    return 0
  fi
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+' || true)"
  if [[ -z "$job_id" ]]; then
    write_failed_rep "$result_file" "$rep" "" "semantic-phases [rep $rep]: could not parse job id from $sub_out"
    return 0
  fi
  record_submitted_job "$job_id"
  if ! wait_for_job_state "$job_id" COMPLETED 60; then
    write_failed_rep "$result_file" "$rep" "$job_id" "semantic-phases [rep $rep] job $job_id did not COMPLETE"
    return 0
  fi

  if ! inctr_at "$ddir" hpc-compose events -f "$ddir/compose.yaml" --job-id "$job_id" --kind phase. --format json >"$hdir/events.json"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "semantic-phases [rep $rep] events failed"
    return 0
  fi
  if ! inctr_at "$ddir" hpc-compose stats -f "$ddir/compose.yaml" --job-id "$job_id" --summary --by-phase --format json >"$hdir/stats_phases.json"; then
    write_failed_rep "$result_file" "$rep" "$job_id" "semantic-phases [rep $rep] stats --by-phase failed"
    return 0
  fi

  if ! python3 "$repo_root/scripts/devcluster_case_assert.py" drill-semantic-phases \
    --events "$hdir/events.json" \
    --stats "$hdir/stats_phases.json" \
    --rep "$rep" \
    --job-id "$job_id" \
    --out "$result_file"; then
    err_msg "semantic-phases [rep $rep] assertions failed (job $job_id)"
    overall_ok=0
    return 0
  fi
  pass "semantic-phases [rep $rep/$reps] verified live marker+log phase events and stats --by-phase conservation (job $job_id)"
}

selected_drills=()
case "$drill_select" in
  all)
    selected_drills=(load-blackout multinode-watchdog walltime-kill lifecycle-recovery semantic-phases)
    ;;
  *)
    selected_drills=("$drill_select")
    ;;
esac

for drill_id in "${selected_drills[@]}"; do
  for rep in $(seq 1 "$reps"); do
    case "$drill_id" in
      load-blackout)      run_load_blackout "$rep" ;;
      multinode-watchdog) run_multinode_watchdog "$rep" ;;
      walltime-kill)      run_walltime_kill "$rep" ;;
      lifecycle-recovery) run_lifecycle_recovery "$rep" ;;
      semantic-phases)    run_semantic_phases "$rep" ;;
    esac
  done
done

if [[ -n "$out_path" ]]; then
  python3 "$repo_root/scripts/devcluster_case_assert.py" drill-aggregate \
    --host-dir "$host_case_dir" \
    --out "$out_path" \
    --tool-version "$tool_version" \
    --timestamp-utc "$timestamp_utc" \
    --reps "$reps" \
    --drills "${selected_drills[@]}"
  note "Wrote structured drill report to $out_path"
fi

if [[ "$overall_ok" != "1" ]]; then
  fail "One or more evaluation drills failed ($drill_select, reps=$reps)"
fi

case_ok=1
note "All requested evaluation drills passed ($drill_select, reps=$reps)"
