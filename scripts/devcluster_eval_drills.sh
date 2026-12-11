#!/usr/bin/env bash
# Opt-in live dev-cluster evaluation fault-injection & lifecycle drills.
#
# Exercises analytic simulated-GPU load-transition blackouts, 1-of-2-node GPU
# collector outages (proving watchdog false-positive suppression), Slurm
# walltime TIMEOUT reconciliation, and multi-service lifecycle recovery
# (`complete_on`, live in-place `restart`, and `cancel --graceful`).
#
# Run via:
#   just dev-cluster-case eval-drills
# Or select one drill:
#   DEVCLUSTER_EVAL_DRILL=load-blackout just dev-cluster-case eval-drills
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
container="hpc-compose-devcluster"
drill_select="${DEVCLUSTER_EVAL_DRILL:-all}"
case "$drill_select" in
  all | load-blackout | multinode-watchdog | walltime-kill | lifecycle-recovery | semantic-phases) ;;
  *)
    printf 'unknown DEVCLUSTER_EVAL_DRILL=%s (expected all|load-blackout|multinode-watchdog|walltime-kill|lifecycle-recovery|semantic-phases)\n' "$drill_select" >&2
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
fail() { printf '  %bFAIL%b %s\n' "$red" "$reset" "$*" >&2; exit 1; }

# shellcheck source=scripts/devcluster_engine.sh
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

finish() {
  local status=$?
  cancel_submitted_jobs
  if [[ "$simgpu_switched" == "1" ]]; then
    note "Restoring default dev-cluster simgpu topology (node2 GPU only)"
    "$repo_root/scripts/devcluster.sh" simgpu default >/dev/null 2>&1 || true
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

note "Booting dev-cluster for evaluation drills ($drill_select)"
"$repo_root/scripts/devcluster.sh" up >/dev/null
inctr mkdir -p "$container_case_dir"

# ---------------------------------------------------------------------------
# Drill 1: Analytic simulated-GPU load-transition blackout + paired baselines
# ---------------------------------------------------------------------------
run_load_blackout() {
  local ddir="$container_case_dir/load-blackout"
  local hdir="$host_case_dir/load-blackout"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir/fakebin"
  note "Drill 1: load-blackout (250W -> 25W transition inside hanging nvidia-smi blackout)"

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
x-slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  gpus: 1
  time: '00:03:00'
  metrics:
    enabled: true
    interval_seconds: 2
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

  local sub_out job_id
  sub_out="$(inctr_at "$ddir" env PATH="$ddir/fakebin:/usr/local/bin:/usr/bin:/bin" HPC_COMPOSE_METRICS_TIMEOUT_SECONDS=1 \
    hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)" \
    || fail "load-blackout up failed: $sub_out"
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+')"
  [[ -n "$job_id" ]] || fail "load-blackout: could not parse job id from $sub_out"
  record_submitted_job "$job_id"
  wait_for_job_state "$job_id" COMPLETED 60 || fail "load-blackout job $job_id did not COMPLETE"

  inctr_at "$ddir" hpc-compose stats -f "$ddir/compose.yaml" --job-id "$job_id" --summary --format json \
    >"$hdir/stats.json" || fail "load-blackout stats failed"
  inctr cat "$ddir/manual.csv" >"$hdir/manual.csv" || fail "load-blackout manual.csv missing"
  inctr cat "$ddir/schedule.txt" >"$hdir/schedule.txt" || fail "load-blackout schedule.txt missing"
  inctr cat "$ddir/.hpc-compose/$job_id/metrics/gpu.jsonl" >"$hdir/gpu.jsonl" || fail "load-blackout gpu.jsonl missing"

  python3 - "$repo_root/scripts" "$hdir/manual.csv" "$hdir/schedule.txt" "$hdir/truth.json" <<'PY'
import json, sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
import eval_baselines

samples = eval_baselines.load_nvidia_smi_csv(Path(sys.argv[2]))
assert samples, "manual.csv produced no samples"
t_start, t_claim_end, t_end = (float(x) for x in Path(sys.argv[3]).read_text(encoding="utf-8").split())
first_ts = min(s.ts for s in samples)
last_ts = max(s.ts for s in samples)
devices = sorted({(s.node, s.device_id) for s in samples})
assert devices, "manual.csv had no devices"
active_truth = eval_baselines.analytic_truth(first_ts, last_ts, [(min(first_ts, t_start), t_claim_end)], gpu_count=1)
idle_gpu_count = max(0, len(devices) - 1)
idle_truth = eval_baselines.analytic_truth(first_ts, last_ts, [], gpu_count=idle_gpu_count) if idle_gpu_count else {"energy_j": 0.0, "idle_gpu_s": 0.0}
total_energy_j = round(active_truth["energy_j"] + idle_truth["energy_j"], 2)
truth = {
    "window_start_s": first_ts,
    "window_end_s": last_ts,
    "claim_end_s": t_claim_end,
    "schedule_end_s": t_end,
    "gpu_count": len(devices),
    "energy_j": total_energy_j,
    "energy_wh": round(total_energy_j / 3600.0, 4),
    "idle_gpu_s": round(active_truth["idle_gpu_s"] + idle_truth["idle_gpu_s"], 2),
}
Path(sys.argv[4]).write_text(json.dumps(truth, indent=2) + "\n", encoding="utf-8")
PY

  python3 "$repo_root/scripts/eval_baselines.py" compare \
    --manual-csv "$hdir/manual.csv" \
    --hpc-stats-json "$hdir/stats.json" \
    --truth-json "$hdir/truth.json" \
    --expected-interval 1 \
    --out "$hdir/compare-manual.json" || fail "eval_baselines.py compare (manual.csv) failed"

  python3 "$repo_root/scripts/eval_baselines.py" compare \
    --gpu-jsonl "$hdir/gpu.jsonl" \
    --hpc-stats-json "$hdir/stats.json" \
    --truth-json "$hdir/truth.json" \
    --expected-interval 2 \
    --out "$hdir/compare.json" || fail "eval_baselines.py compare (gpu.jsonl) failed"

  python3 - "$hdir/compare.json" "$hdir/compare-manual.json" <<'PY'
import json, sys
data = json.load(open(sys.argv[1]))
mdata = json.load(open(sys.argv[2]))
hpc = data["hpc_compose"]
naive_jsonl = data["manual_naive"]
gap_jsonl = data["manual_gap_aware"]
manual_naive = mdata["manual_naive"]
manual_gap = mdata["manual_gap_aware"]
truth = mdata["truth"]

cov = hpc.get("gpu_coverage") or {}
assert cov.get("degraded") is True, f"expected degraded gpu coverage: {cov}"
assert (hpc.get("uncovered_s") or 0) > 0, f"expected uncovered_s > 0: {hpc}"
basis = hpc.get("gpu_energy_basis") or ""
assert "outage_excluded" in basis, f"expected outage_excluded in gpu_energy_basis: {basis}"
assert hpc.get("energy_j") is not None, f"expected numeric hpc energy_j: {hpc}"

assert gap_jsonl["gap_count"] >= 1 and gap_jsonl["degraded"] is True, f"expected gpu.jsonl blackout gap: {gap_jsonl}"
assert naive_jsonl["energy_j"] > gap_jsonl["energy_j"], (
    f"expected naive bridging to exceed gap-excluded energy on gpu.jsonl: naive={naive_jsonl} gap={gap_jsonl}"
)
assert naive_jsonl["energy_j"] > hpc["energy_j"], (
    f"expected naive bridging to diverge above outage-excluded hpc energy: naive={naive_jsonl} hpc={hpc}"
)

assert manual_gap["gap_count"] >= 1 and manual_gap["uncovered_s"] > 0 and manual_gap["degraded"] is True, (
    f"manual.csv logger must experience blackout through injected PATH: {manual_gap}"
)
assert manual_naive["energy_j"] > manual_gap["energy_j"], (
    f"expected manual.csv naive bridging to exceed gap-excluded energy: naive={manual_naive} gap={manual_gap}"
)
assert manual_naive["energy_j"] > hpc["energy_j"], (
    f"expected manual.csv naive energy to diverge from outage-excluded hpc energy: naive={manual_naive} hpc={hpc}"
)
assert abs(manual_naive["energy_j"] - truth["energy_j"]) > 100.0, (
    f"expected manual.csv naive trapezoid to diverge from asymmetric known-answer truth: naive={manual_naive} truth={truth}"
)
assert manual_naive["uncovered_s"] == 0.0 and manual_naive["degraded"] is False, (
    f"naive baseline should not disclose outage: {manual_naive}"
)
PY
  pass "load-blackout verified degraded sampler_timeout, outage_excluded energy, and manual.csv/gpu.jsonl divergence (job $job_id)"
}

# ---------------------------------------------------------------------------
# Drill 2: 1-of-2-node GPU collector outage -> watchdog suppression
# ---------------------------------------------------------------------------
run_multinode_watchdog() {
  local ddir="$container_case_dir/multinode-watchdog"
  local hdir="$host_case_dir/multinode-watchdog"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir/fakebin"
  note "Drill 2: multinode-watchdog (2-node GPU job with node2 collector failure -> watchdog suppresses idle)"

  simgpu_switched=1
  "$repo_root/scripts/devcluster.sh" simgpu all >/dev/null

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
x-slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 2
  gpus_per_node: 1
  time: '00:03:00'
  metrics:
    enabled: true
    interval_seconds: 2
    collectors: [gpu, cpu]
  watchdog:
    enabled: true
    action: warn
    grace_period_seconds: 1
    gpu:
      window_seconds: 4
      compute_below_pct: 10
services:
  idle_worker:
    image: unused
    command: ['/bin/bash', '-lc', 'sleep 10']
    x-slurm:
      placement:
        node_range: '0'
EOF"

  local sub_out job_id
  sub_out="$(inctr_at "$ddir" env PATH="$ddir/fakebin:/usr/local/bin:/usr/bin:/bin" \
    hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)" \
    || fail "multinode-watchdog up failed: $sub_out"
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+')"
  [[ -n "$job_id" ]] || fail "multinode-watchdog: could not parse job id"
  record_submitted_job "$job_id"
  wait_for_job_state "$job_id" COMPLETED 60 || fail "multinode-watchdog job $job_id did not COMPLETE"

  inctr_at "$ddir" hpc-compose stats -f "$ddir/compose.yaml" --job-id "$job_id" --summary --format json \
    >"$hdir/stats.json" || fail "multinode-watchdog stats failed"

  python3 - "$hdir/stats.json" <<'PY'
import json, sys
stats = json.load(open(sys.argv[1]))
collectors = (stats.get("sampler") or {}).get("collectors") or []
gpu = next((c.get("coverage") for c in collectors if c.get("name") == "gpu"), None)
assert gpu is not None, f"missing gpu collector coverage: {collectors}"
assert gpu["expected_nodes"] == 2, f"expected 2 nodes: {gpu}"
assert gpu["observed_nodes"] < 2 and gpu["degraded"] is True, f"expected degraded partial coverage: {gpu}"
wd = stats.get("watchdog")
assert isinstance(wd, dict), f"missing watchdog snapshot: {stats}"
assert wd.get("enabled") is True, f"expected watchdog enabled: {wd}"
assert wd.get("status") != "warning", f"watchdog status must not be warning on partial coverage: {wd}"
obs = wd.get("observations") or []
gpu_idle_warns = [
    o for o in obs if o.get("resource") == "gpu" and o.get("status") == "warning"
]
assert not gpu_idle_warns, f"watchdog must suppress allocation-wide GPU idle alert on partial coverage: {obs}"
PY
  "$repo_root/scripts/devcluster.sh" simgpu default >/dev/null
  simgpu_switched=0
  pass "multinode-watchdog suppressed unsafe allocation-wide GPU idle alert on 1/2-node coverage (job $job_id)"
}

# ---------------------------------------------------------------------------
# Drill 3: Slurm walltime kill (TIMEOUT) reconciliation
# ---------------------------------------------------------------------------
run_walltime_kill() {
  local ddir="$container_case_dir/walltime-kill"
  local hdir="$host_case_dir/walltime-kill"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir"
  note "Drill 3: walltime-kill (TIMEOUT reconciliation + status --verify)"

  inctr bash -lc "cat > '$ddir/compose.yaml' <<'EOF'
name: eval-walltime-kill
runtime:
  backend: host
x-slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  time: '00:01:00'
services:
  sleeper:
    image: unused
    command: ['/bin/bash', '-lc', 'sleep 300']
EOF"

  local sub_out job_id
  sub_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)" \
    || fail "walltime-kill up failed: $sub_out"
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+')"
  [[ -n "$job_id" ]] || fail "walltime-kill: could not parse job id"
  record_submitted_job "$job_id"
  wait_for_running "$job_id" 30 || fail "walltime-kill job $job_id never reached RUNNING"

  # Wait up to 90s for the 1-minute walltime limit to expire in Slurm.
  wait_for_job_state "$job_id" TIMEOUT 95 || fail "walltime-kill job $job_id did not reach TIMEOUT"
  inctr_at "$ddir" hpc-compose status -f "$ddir/compose.yaml" --job-id "$job_id" --verify --format json \
    >"$hdir/status.json" || true

  python3 - "$hdir/status.json" <<'PY'
import json, sys
st = json.load(open(sys.argv[1]))
assert st["scheduler"]["state"] == "TIMEOUT", st["scheduler"]
assert st["scheduler"]["failed"] is True, st["scheduler"]
svc = st["services"][0]
assert svc["status"] not in ("running", "ready"), f"dead service stuck in active state: {svc}"
ver = st.get("verification") or {}
checks = ver.get("checks") or []
assert checks, f"expected non-empty verification checks: {ver}"
svr_checks = [c for c in checks if c.get("id") == "scheduler-vs-runtime"]
assert svr_checks, f"missing scheduler-vs-runtime verification check: {checks}"
errs = [
    c
    for c in svr_checks
    if c.get("status") == "failed" or c.get("severity") == "error"
]
assert not errs, f"unexpected scheduler-vs-runtime error after TIMEOUT: {errs}"
PY
  pass "walltime-kill reconciled TIMEOUT cleanly without stale active service state (job $job_id)"
}

# ---------------------------------------------------------------------------
# Drill 4: Multi-service lifecycle recovery (complete_on, restart, cancel --graceful)
# ---------------------------------------------------------------------------
run_lifecycle_recovery() {
  local ddir="$container_case_dir/lifecycle-recovery"
  local hdir="$host_case_dir/lifecycle-recovery"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir"
  note "Drill 4: lifecycle-recovery (complete_on + in-place restart + cancel --graceful)"

  # 4a + 4b: coupled server + driver with in-place restart of driver, then complete_on teardown.
  inctr bash -lc "cat > '$ddir/restart-compose.yaml' <<'EOF'
name: eval-lifecycle-restart
runtime:
  backend: host
x-slurm:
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
      timeout_seconds: 30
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

  local sub_out job_id
  sub_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/restart-compose.yaml" --detach --skip-prepare --no-preflight 2>&1)" \
    || fail "lifecycle restart up failed: $sub_out"
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+')"
  [[ -n "$job_id" ]] || fail "lifecycle restart: could not parse job id"
  record_submitted_job "$job_id"

  for _ in $(seq 1 30); do
    if inctr test -f "$ddir/driver-first-pass.flag"; then break; fi
    sleep 1
  done
  inctr test -f "$ddir/driver-first-pass.flag" || fail "driver never started first pass"
  inctr touch "$ddir/driver-restarted.flag"
  inctr_at "$ddir" hpc-compose restart -f "$ddir/restart-compose.yaml" --job-id "$job_id" driver >/dev/null \
    || fail "in-place restart driver failed"
  wait_for_job_state "$job_id" COMPLETED 45 || fail "lifecycle restart job $job_id did not COMPLETE"

  inctr_at "$ddir" hpc-compose ps -f "$ddir/restart-compose.yaml" --job-id "$job_id" --format json \
    >"$hdir/restart-ps.json" || fail "lifecycle restart ps failed"
  python3 - "$hdir/restart-ps.json" <<'PY'
import json, sys
ps = json.load(open(sys.argv[1]))
by_name = {s["service_name"]: s for s in ps["services"]}
assert by_name["driver"]["restart_count"] == 1, by_name["driver"]
assert by_name["server"]["restart_count"] == 0, by_name["server"]
assert by_name["server"]["stop_reason"] == "completed_trigger", by_name["server"]
PY
  pass "in-place restart recovered driver while keeping server warm + complete_on teardown clean (job $job_id)"

  # 4c: cancel --graceful salvages artifacts and preserves tracked metadata.
  inctr bash -lc "cat > '$ddir/graceful-compose.yaml' <<'EOF'
name: eval-graceful-cancel
runtime:
  backend: host
x-slurm:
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

  local g_out g_id
  g_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/graceful-compose.yaml" --detach --skip-prepare --no-preflight 2>&1)" \
    || fail "graceful cancel up failed: $g_out"
  g_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$g_out" | head -n1 | grep -oE '[0-9]+')"
  [[ -n "$g_id" ]] || fail "graceful cancel: could not parse job id"
  record_submitted_job "$g_id"
  for _ in $(seq 1 30); do
    if inctr test -f "$ddir/graceful-ready.flag"; then break; fi
    sleep 1
  done
  inctr test -f "$ddir/graceful-ready.flag" || fail "graceful worker never wrote partial output"
  inctr_at "$ddir" hpc-compose cancel -f "$ddir/graceful-compose.yaml" --job-id "$g_id" --graceful --yes >/dev/null \
    || fail "cancel --graceful failed"
  inctr test -f "$ddir/.hpc-compose/$g_id/artifacts/manifest.json" \
    || fail "cancel --graceful did not write artifacts/manifest.json"
  inctr test -f "$ddir/.hpc-compose/$g_id/artifacts/payload/partial.txt" \
    || fail "cancel --graceful did not salvage partial.txt"
  inctr_at "$ddir" hpc-compose status -f "$ddir/graceful-compose.yaml" --job-id "$g_id" --format json >/dev/null \
    || fail "cancel --graceful did not preserve tracked metadata"
  pass "cancel --graceful salvaged partial artifact and preserved tracked metadata (job $g_id)"
}

# ---------------------------------------------------------------------------
# Drill 5: Declarative semantic phases (service + marker + log) & --by-phase
# ---------------------------------------------------------------------------
run_semantic_phases() {
  local ddir="$container_case_dir/semantic-phases"
  local hdir="$host_case_dir/semantic-phases"
  mkdir -p "$hdir"
  inctr mkdir -p "$ddir"
  note "Drill 5: semantic-phases (x-slurm.phases service+marker+log on live Slurm + stats --by-phase conservation)"

  inctr bash -lc "cat > '$ddir/compose.yaml' <<'EOF'
name: eval-semantic-phases
runtime:
  backend: host
x-slurm:
  cache_dir: /var/cache/hpc-compose
  nodes: 1
  gpus: 1
  time: '00:03:00'
  metrics:
    enabled: true
    interval_seconds: 2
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

  local sub_out job_id
  sub_out="$(inctr_at "$ddir" hpc-compose up -f "$ddir/compose.yaml" --detach --skip-prepare --no-preflight 2>&1)" \
    || fail "semantic-phases up failed: $sub_out"
  job_id="$(grep -oE 'Submitted batch job [0-9]+' <<< "$sub_out" | head -n1 | grep -oE '[0-9]+')"
  [[ -n "$job_id" ]] || fail "semantic-phases: could not parse job id from $sub_out"
  record_submitted_job "$job_id"
  wait_for_job_state "$job_id" COMPLETED 60 || fail "semantic-phases job $job_id did not COMPLETE"

  inctr_at "$ddir" hpc-compose events -f "$ddir/compose.yaml" --job-id "$job_id" --kind phase. --format json \
    >"$hdir/events.json" || fail "semantic-phases events failed"
  inctr_at "$ddir" hpc-compose stats -f "$ddir/compose.yaml" --job-id "$job_id" --summary --by-phase --format json \
    >"$hdir/stats_phases.json" || fail "semantic-phases stats --by-phase failed"

  python3 - "$hdir/events.json" "$hdir/stats_phases.json" <<'PY'
import json, sys
events_doc = json.load(open(sys.argv[1]))
stats_doc = json.load(open(sys.argv[2]))
events = events_doc.get("events") or []
entered = [e.get("phase") for e in events if e.get("kind") == "phase.entered"]
assert "warmup" in entered and "eval" in entered, f"expected warmup and eval in phase.entered: {events}"
phases = stats_doc.get("phases") or {}
assert phases.get("source") == "declared", f"expected declared phases source: {phases}"
cons = phases.get("conservation") or {}
assert cons.get("conserved_within_tolerance") is True, f"conservation check failed: {cons}"
PY
  pass "semantic-phases verified live marker+log phase events and stats --by-phase conservation (job $job_id)"
}

case "$drill_select" in
  all)
    run_load_blackout
    run_multinode_watchdog
    run_walltime_kill
    run_lifecycle_recovery
    run_semantic_phases
    ;;
  load-blackout) run_load_blackout ;;
  multinode-watchdog) run_multinode_watchdog ;;
  walltime-kill) run_walltime_kill ;;
  lifecycle-recovery) run_lifecycle_recovery ;;
  semantic-phases) run_semantic_phases ;;
esac

case_ok=1
note "All requested evaluation drills passed ($drill_select)"
