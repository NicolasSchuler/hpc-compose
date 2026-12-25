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
  python3 - "$result_file" "$rep" "$job_id" "$reason" <<'PY'
import json, pathlib, sys
out_path, rep, job_id, reason = pathlib.Path(sys.argv[1]), int(sys.argv[2]), sys.argv[3] or None, sys.argv[4]
payload = {"rep": rep, "passed": False, "job_id": job_id, "error": reason}
out_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
PY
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

  if ! python3 - "$repo_root/scripts" "$hdir/manual.csv" "$hdir/schedule.txt" "$hdir/truth.json" <<'PY'
import datetime as dt
import json, sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
import eval_baselines

samples = eval_baselines.load_nvidia_smi_csv(Path(sys.argv[2]), naive_tz=dt.timezone.utc)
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
  then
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

  if ! python3 - "$hdir/compare.json" "$hdir/compare-manual.json" "$rep" "$job_id" "$result_file" <<'PY'
import json, pathlib, sys

data = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
mdata = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding="utf-8"))
rep = int(sys.argv[3])
job_id = sys.argv[4]
out_path = pathlib.Path(sys.argv[5])

hpc = data["hpc_compose"]
naive_jsonl = data["manual_naive"]
gap_jsonl = data["manual_gap_aware"]
manual_naive = mdata["manual_naive"]
manual_gap = mdata["manual_gap_aware"]
truth = mdata["truth"]

cov = hpc.get("gpu_coverage") or {}
basis = hpc.get("gpu_energy_basis") or ""
outage_excluded = "outage_excluded" in basis
truth_e = float(truth["energy_j"])
manual_naive_e = float(manual_naive["energy_j"])
manual_gap_e = float(manual_gap["energy_j"])
hpc_e = float(hpc["energy_j"]) if hpc.get("energy_j") is not None else None
hpc_uncovered = float(hpc["uncovered_s"]) if hpc.get("uncovered_s") is not None else None
hpc_cov_ratio = float(hpc["coverage_ratio"]) if hpc.get("coverage_ratio") is not None else None

errors = []
if cov.get("degraded") is not True:
    errors.append(f"expected degraded gpu coverage: {cov}")
if not ((hpc_uncovered or 0.0) > 0.0):
    errors.append(f"expected uncovered_s > 0: {hpc}")
if not outage_excluded:
    errors.append(f"expected outage_excluded in gpu_energy_basis: {basis}")
if hpc_e is None:
    errors.append(f"expected numeric hpc energy_j: {hpc}")
if not (gap_jsonl["gap_count"] >= 1 and gap_jsonl["degraded"] is True):
    errors.append(f"expected gpu.jsonl blackout gap: {gap_jsonl}")
if not (naive_jsonl["energy_j"] > gap_jsonl["energy_j"]):
    errors.append(f"expected naive bridging > gap-excluded on gpu.jsonl: naive={naive_jsonl} gap={gap_jsonl}")
if hpc_e is not None and not (naive_jsonl["energy_j"] > hpc_e):
    errors.append(f"expected naive bridging > outage-excluded hpc energy: naive={naive_jsonl} hpc={hpc}")
if not (manual_gap["gap_count"] >= 1 and manual_gap["uncovered_s"] > 0 and manual_gap["degraded"] is True):
    errors.append(f"manual.csv logger must experience blackout: {manual_gap}")
if not (manual_naive_e > manual_gap_e):
    errors.append(f"expected manual.csv naive > gap-excluded: naive={manual_naive} gap={manual_gap}")
if hpc_e is not None and not (manual_naive_e > hpc_e):
    errors.append(f"expected manual.csv naive > hpc energy: naive={manual_naive} hpc={hpc}")
if hpc_e is not None and not (hpc_e <= truth_e + 450.0):
    errors.append(f"expected hpc energy <= truth + 450 J (lower-bound soundness): hpc={hpc_e} truth={truth_e}")
if not (abs(manual_naive_e - truth_e) > 100.0):
    errors.append(f"expected manual.csv naive to diverge >100 J from truth: naive={manual_naive} truth={truth}")
if not (manual_naive["uncovered_s"] == 0.0 and manual_naive["degraded"] is False):
    errors.append(f"naive baseline should not disclose outage: {manual_naive}")

passed = len(errors) == 0
record = {
    "rep": rep,
    "passed": passed,
    "job_id": job_id,
    "truth_energy_j": round(truth_e, 2),
    "manual_naive_energy_j": round(manual_naive_e, 2),
    "manual_naive_error_j": round(manual_naive_e - truth_e, 2),
    "manual_gap_aware_energy_j": round(manual_gap_e, 2),
    "hpc_energy_j": round(hpc_e, 2) if hpc_e is not None else None,
    "hpc_uncovered_s": round(hpc_uncovered, 2) if hpc_uncovered is not None else None,
    "hpc_coverage_ratio": round(hpc_cov_ratio, 4) if hpc_cov_ratio is not None else None,
    "outage_excluded": outage_excluded,
}
if errors:
    record["errors"] = errors
out_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
if not passed:
    for msg in errors:
        print(msg, file=sys.stderr)
    sys.exit(1)
PY
  then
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

  if ! python3 - "$hdir/stats.json" "$rep" "$job_id" "$result_file" <<'PY'
import json, pathlib, sys

stats = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
rep = int(sys.argv[2])
job_id = sys.argv[3]
out_path = pathlib.Path(sys.argv[4])

collectors = (stats.get("sampler") or {}).get("collectors") or []
gpu = next((c.get("coverage") for c in collectors if c.get("name") == "gpu"), None)
wd = stats.get("watchdog")
obs = (wd.get("observations") or []) if isinstance(wd, dict) else []
gpu_idle_warns = [
    o for o in obs if o.get("resource") == "gpu" and o.get("status") == "warning"
]

expected_nodes = gpu.get("expected_nodes") if isinstance(gpu, dict) else None
observed_nodes = gpu.get("observed_nodes") if isinstance(gpu, dict) else None
degraded = bool(gpu.get("degraded")) if isinstance(gpu, dict) else False

errors = []
if gpu is None:
    errors.append(f"missing gpu collector coverage: {collectors}")
else:
    if expected_nodes != 2:
        errors.append(f"expected 2 nodes: {gpu}")
    if not (observed_nodes is not None and observed_nodes < 2 and degraded is True):
        errors.append(f"expected degraded partial coverage: {gpu}")
if not isinstance(wd, dict):
    errors.append(f"missing watchdog snapshot: {stats}")
else:
    if wd.get("enabled") is not True:
        errors.append(f"expected watchdog enabled: {wd}")
    if wd.get("status") == "warning":
        errors.append(f"watchdog status must not be warning on partial coverage: {wd}")
if gpu_idle_warns:
    errors.append(f"watchdog must suppress allocation-wide GPU idle alert on partial coverage: {obs}")

passed = len(errors) == 0
record = {
    "rep": rep,
    "passed": passed,
    "job_id": job_id,
    "expected_nodes": expected_nodes,
    "observed_nodes": observed_nodes,
    "degraded": degraded,
    "gpu_idle_warnings": len(gpu_idle_warns),
}
if errors:
    record["errors"] = errors
out_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
if not passed:
    for msg in errors:
        print(msg, file=sys.stderr)
    sys.exit(1)
PY
  then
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

  if ! python3 - "$hdir/status.json" "$rep" "$job_id" "$result_file" <<'PY'
import json, pathlib, sys

st = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
rep = int(sys.argv[2])
job_id = sys.argv[3]
out_path = pathlib.Path(sys.argv[4])

sched = st.get("scheduler") or {}
scheduler_state = sched.get("state")
services = st.get("services") or []
stale_active = sum(1 for s in services if s.get("status") in ("running", "ready"))
ver = st.get("verification") or {}
checks = ver.get("checks") or []
svr_checks = [c for c in checks if c.get("id") == "scheduler-vs-runtime"]
errs = [
    c
    for c in svr_checks
    if c.get("status") == "failed" or c.get("severity") == "error"
]

errors = []
if scheduler_state != "TIMEOUT":
    errors.append(f"expected TIMEOUT scheduler state: {sched}")
if sched.get("failed") is not True:
    errors.append(f"expected scheduler.failed == True: {sched}")
if not services:
    errors.append("missing service status entries")
if stale_active != 0:
    errors.append(f"dead service stuck in active state: {services}")
if not checks:
    errors.append(f"expected non-empty verification checks: {ver}")
if not svr_checks:
    errors.append(f"missing scheduler-vs-runtime verification check: {checks}")
if errs:
    errors.append(f"unexpected scheduler-vs-runtime error after TIMEOUT: {errs}")

passed = len(errors) == 0
record = {
    "rep": rep,
    "passed": passed,
    "job_id": job_id,
    "scheduler_state": scheduler_state,
    "stale_active_services": stale_active,
    "verification_errors": len(errs),
}
if errors:
    record["errors"] = errors
out_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
if not passed:
    for msg in errors:
        print(msg, file=sys.stderr)
    sys.exit(1)
PY
  then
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

  if ! python3 - "$hdir/restart-ps.json" "$rep" "$job_id" "$g_id" "$manifest_ok" "$partial_ok" "$status_ok" "$salvaged_bytes" "$result_file" <<'PY'
import json, pathlib, sys

ps = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
rep = int(sys.argv[2])
job_id = sys.argv[3]
g_id = sys.argv[4]
manifest_ok = int(sys.argv[5]) == 1
partial_ok = int(sys.argv[6]) == 1
status_ok = int(sys.argv[7]) == 1
salvaged_bytes = int(sys.argv[8])
out_path = pathlib.Path(sys.argv[9])

by_name = {s["service_name"]: s for s in ps.get("services") or []}
drv = by_name.get("driver") or {}
srv = by_name.get("server") or {}
driver_restart_count = drv.get("restart_count")
server_restart_count = srv.get("restart_count")
server_stop_reason = srv.get("stop_reason")

errors = []
if driver_restart_count != 1:
    errors.append(f"expected driver restart_count == 1: {drv}")
if server_restart_count != 0:
    errors.append(f"expected server restart_count == 0: {srv}")
if server_stop_reason != "completed_trigger":
    errors.append(f"expected server stop_reason == completed_trigger: {srv}")
if not manifest_ok:
    errors.append("cancel --graceful did not write artifacts/manifest.json")
if not partial_ok or salvaged_bytes <= 0:
    errors.append(f"cancel --graceful did not salvage non-empty partial.txt (bytes={salvaged_bytes})")
if not status_ok:
    errors.append("cancel --graceful did not preserve tracked metadata")

passed = len(errors) == 0
record = {
    "rep": rep,
    "passed": passed,
    "job_id": job_id,
    "graceful_job_id": g_id,
    "driver_restart_count": driver_restart_count,
    "server_restart_count": server_restart_count,
    "server_stop_reason": server_stop_reason,
    "salvaged_bytes": salvaged_bytes,
}
if errors:
    record["errors"] = errors
out_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
if not passed:
    for msg in errors:
        print(msg, file=sys.stderr)
    sys.exit(1)
PY
  then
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

  if ! python3 - "$hdir/events.json" "$hdir/stats_phases.json" "$rep" "$job_id" "$result_file" <<'PY'
import json, pathlib, sys

events_doc = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
stats_doc = json.loads(pathlib.Path(sys.argv[2]).read_text(encoding="utf-8"))
rep = int(sys.argv[3])
job_id = sys.argv[4]
out_path = pathlib.Path(sys.argv[5])

events = events_doc.get("events") or []
entered = [e.get("phase") for e in events if e.get("kind") == "phase.entered" and e.get("phase")]
phases = stats_doc.get("phases") or {}
cons = phases.get("conservation") or {}
conserved = bool(cons.get("conserved_within_tolerance"))
tot_wh = cons.get("gpu_energy_wh_total")
if tot_wh is not None:
    attributed_wh = (
        float(cons.get("main_track_gpu_energy_wh") or 0.0)
        + float(cons.get("unattributed_gpu_energy_wh") or 0.0)
        + float(cons.get("withheld_sub_interval_gpu_energy_wh") or 0.0)
        + float(cons.get("partial_coverage_residual_gpu_energy_wh") or 0.0)
    )
    conservation_diff_j = round((float(tot_wh) - attributed_wh) * 3600.0, 4)
else:
    conservation_diff_j = 0.0
conservation_tolerance_j = 5.0

errors = []
if "warmup" not in entered or "eval" not in entered:
    errors.append(f"expected warmup and eval in phase.entered: {events}")
if phases.get("source") != "declared":
    errors.append(f"expected declared phases source: {phases}")
if not conserved:
    errors.append(f"conservation check failed: {cons}")

passed = len(errors) == 0
record = {
    "rep": rep,
    "passed": passed,
    "job_id": job_id,
    "entered_phases": entered,
    "conserved_within_tolerance": conserved,
    "conservation_diff_j": conservation_diff_j,
    "conservation_tolerance_j": conservation_tolerance_j,
}
if errors:
    record["errors"] = errors
out_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
if not passed:
    for msg in errors:
        print(msg, file=sys.stderr)
    sys.exit(1)
PY
  then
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
  python3 - "$host_case_dir" "$out_path" "$tool_version" "$timestamp_utc" "$reps" "${selected_drills[@]}" <<'PY'
import json, os, pathlib, sys

host_dir = pathlib.Path(sys.argv[1])
out_path = pathlib.Path(sys.argv[2])
tool_version = sys.argv[3]
timestamp_utc = sys.argv[4]
reps = int(sys.argv[5])
selected = sys.argv[6:]

META = {
    "load-blackout": (
        "SimGPU 250W-to-25W blackout (analytic)",
        "known answer, simgpu",
    ),
    "multinode-watchdog": (
        "1-of-2-node GPU collector outage",
        "known answer, simgpu",
    ),
    "walltime-kill": (
        "Slurm walltime TIMEOUT reconciliation",
        "live Slurm dev-cluster",
    ),
    "lifecycle-recovery": (
        "Restart + complete_on + graceful cancel",
        "live Slurm dev-cluster",
    ),
    "semantic-phases": (
        "Marker+log phases & conservation",
        "live Slurm dev-cluster",
    ),
}

drills_out = []
all_passed = True
for drill_id in selected:
    scenario, tier = META[drill_id]
    rep_rows = []
    for rep in range(1, reps + 1):
        rep_file = host_dir / drill_id / f"rep-{rep}" / "rep_result.json"
        if rep_file.is_file():
            row = json.loads(rep_file.read_text(encoding="utf-8"))
        else:
            row = {"rep": rep, "passed": False, "job_id": None, "error": "missing repetition output"}
        rep_rows.append(row)
    passed_reps = sum(1 for r in rep_rows if r.get("passed") is True)
    if passed_reps != reps:
        all_passed = False
    drills_out.append({
        "id": drill_id,
        "scenario": scenario,
        "tier": tier,
        "passed_reps": passed_reps,
        "total_reps": reps,
        "repetitions": rep_rows,
    })

report = {
    "tool_version": tool_version,
    "timestamp_utc": timestamp_utc,
    "reps": reps,
    "all_passed": all_passed,
    "drills": drills_out,
}

out_path.parent.mkdir(parents=True, exist_ok=True)
tmp_path = out_path.parent / f".{out_path.name}.tmp.{os.getpid()}"
tmp_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
os.replace(tmp_path, out_path)
PY
  note "Wrote structured drill report to $out_path"
fi

if [[ "$overall_ok" != "1" ]]; then
  fail "One or more evaluation drills failed ($drill_select, reps=$reps)"
fi

case_ok=1
note "All requested evaluation drills passed ($drill_select, reps=$reps)"
