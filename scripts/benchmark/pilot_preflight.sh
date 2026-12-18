#!/usr/bin/env bash
# Five-point hardware and Slurm pilot pre-check for lab-gpu-server (Arch Linux + Slurm + RTX 4090).
#
# Checks:
#   1. GPU persistence mode, driver, power limit, clocks, temperature, and RAPL readability.
#   2. Whether Arch `slurm-llnl` ships `acct_gather_energy/gpu`.
#   3. 1 Hz NVML cumulative energy cadence via `scripts/eval_baselines.py nvml-ref`.
#   4. Sampler tick-duration probe (idle command probe + in-job `gpu.jsonl` cadence gate for 1s vs 2s).
#   5. Optional 1-rep workload smoke of `vllm-phase-eval.yaml` + `apptainer-overlay.yaml`, waiting
#      for completion and verifying `stats --summary --by-phase` + conservation.
#
# Usage:
#   scripts/benchmark/pilot_preflight.sh [--out-dir <DIR>] [--skip-workload] [--skip-apptainer] [--dry-run]
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
out_dir="$repo_root/.tmp/benchmark-pilot-$(date -u +%Y%m%dT%H%M%SZ)"
skip_workload=0
skip_apptainer=0
dry_run=0
nvml_probe_s="${PILOT_NVML_SECONDS:-15}"
tick_probe_n="${PILOT_TICK_SAMPLES:-15}"
smoke_timeout_s="${PILOT_SMOKE_TIMEOUT_SECONDS:-900}"
hpc_bin="${HPC_COMPOSE_BIN:-hpc-compose}"

while (( $# > 0 )); do
  case "$1" in
    --out-dir)
      if (( $# < 2 )); then
        echo "--out-dir requires a path argument" >&2
        exit 2
      fi
      out_dir="$2"
      shift 2
      ;;
    --skip-workload)
      skip_workload=1
      shift
      ;;
    --skip-apptainer)
      skip_apptainer=1
      shift
      ;;
    --dry-run)
      dry_run=1
      shift
      ;;
    -h | --help)
      sed -n '2,13p' "${BASH_SOURCE[0]}"
      exit 0
      ;;
    *)
      printf 'unknown argument: %s\n' "$1" >&2
      exit 2
      ;;
  esac
done

mkdir -p "$out_dir"
printf '==> Benchmark pilot pre-check output: %s\n' "$out_dir"

if (( dry_run == 1 )); then
  python3 - "$out_dir/pilot_report.json" "$hpc_bin" <<'PY'
import json, sys
from pathlib import Path

report = {
    "mode": "dry_run",
    "hpc_compose_bin": sys.argv[2],
    "checks": {
        "persistence_mode": {"status": "dry_run", "note": "Run on lab-gpu-server; enable via sudo nvidia-smi -pm 1"},
        "rapl_access": {"status": "dry_run", "note": "Verify read access to /sys/class/powercap/intel-rapl:0/energy_uj"},
        "acct_gather_energy_gpu": {"status": "dry_run", "note": "Verify pacman -Ql slurm-llnl | grep acct_gather_energy"},
        "nvml_1hz_cadence": {"status": "dry_run", "note": "Verify scripts/eval_baselines.py nvml-ref --duration 15"},
        "sampler_tick_gate": {"status": "dry_run", "recommended_interval_arms": ["1s_or_2s_pending_pilot", "5s", "30s"]},
        "vllm_phase_eval_smoke": {"status": "dry_run", "spec": "scripts/benchmark/specs/vllm-phase-eval.yaml"},
        "apptainer_portability_smoke": {"status": "dry_run", "spec": "scripts/benchmark/specs/apptainer-overlay.yaml"},
    },
}
Path(sys.argv[1]).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(json.dumps(report, indent=2))
PY
  exit 0
fi

wait_for_job() {
  local job_id="$1"
  local timeout_s="$2"
  local deadline=$(( $(date +%s) + timeout_s ))
  local state=""
  while (( $(date +%s) < deadline )); do
    if state="$(squeue --noheader --jobs "$job_id" --format='%T' 2>/dev/null)"; then
      state="$(printf '%s' "$state" | tr -d '[:space:]')"
      if [[ -z "$state" ]]; then
        local acct_state
        acct_state="$(sacct -n -X -j "$job_id" --format=State --parsable2 2>/dev/null | head -n1 | tr -d '[:space:]' || true)"
        case "$acct_state" in
          COMPLETED*|FAILED*|CANCELLED*|TIMEOUT*|OUT_OF_MEMORY*|NODE_FAIL*|PREEMPTED*)
            printf '%s\n' "$acct_state"
            return 0
            ;;
        esac
      fi
    fi
    sleep 3
  done
  scancel "$job_id" >/dev/null 2>&1 || true
  printf 'WAIT_TIMEOUT\n'
}

# 1. GPU persistence mode, baseline hardware snapshot, and RAPL readability
gpu_csv="$out_dir/gpu_state.csv"
nvidia-smi \
  --query-gpu=index,name,driver_version,persistence_mode,power.limit,clocks.gr,clocks.mem,temperature.gpu,memory.total \
  --format=csv,noheader,nounits >"$gpu_csv" 2>&1 || true

rapl_json="$out_dir/rapl_probe.json"
python3 "$repo_root/scripts/benchmark/load_generators.py" rapl-read >"$rapl_json" 2>&1 || true

# 2. Check Arch slurm-llnl acct_gather_energy/gpu availability
acct_files="$out_dir/acct_gather_energy_files.txt"
if command -v pacman >/dev/null 2>&1; then
  pacman -Ql slurm-llnl 2>/dev/null | grep -i 'acct_gather_energy' >"$acct_files" || true
else
  find /usr/lib /usr/lib64 -name '*acct_gather_energy*' 2>/dev/null >"$acct_files" || true
fi
scontrol_energy="$out_dir/scontrol_energy.txt"
scontrol show config 2>/dev/null | grep -iE 'AcctGatherEnergy|JobAcctGatherFrequency|Cgroup' >"$scontrol_energy" || true

# 3. 1 Hz NVML cumulative energy cadence check (never aborts report generation on failure)
nvml_jsonl="$out_dir/nvml_cadence.jsonl"
nvml_summary="$out_dir/nvml_cadence_summary.json"
nvml_status="ok"
if python3 "$repo_root/scripts/eval_baselines.py" nvml-ref \
  --out "$nvml_jsonl" \
  --interval 1.0 \
  --duration "$nvml_probe_s" >"$out_dir/nvml_ref.log" 2>&1; then
  python3 "$repo_root/scripts/eval_baselines.py" nvml-summary \
    --in "$nvml_jsonl" \
    --out "$nvml_summary" || nvml_status="summary_failed"
else
  nvml_status="nvml_unavailable"
fi

# 4. Single-node sampler tick-duration probe approximating real `sample_metrics_once`
#    (timeout forks, squeue --steps, two nvidia-smi calls, awk /proc/stat, and metadata JSON write).
#    Note: real in-job tick duration under 8-CPU load is also measured from Check #5's gpu.jsonl below.
now_ns() {
  local raw
  raw="$(date +%s%N 2>/dev/null || true)"
  if [[ "$raw" =~ ^[0-9]+$ ]]; then
    printf '%s\n' "$raw"
  else
    python3 -c 'import time; print(time.monotonic_ns())'
  fi
}

tick_times="$out_dir/sampler_tick_ms.txt"
: >"$tick_times"
tmp_meta="$out_dir/.probe_meta.json"
for (( i = 1; i <= tick_probe_n; i++ )); do
  t0_ns="$(now_ns)"
  timeout 2 squeue --noheader --steps --format='%i|%j' >/dev/null 2>&1 || true
  timeout 2 nvidia-smi \
    --query-gpu=index,uuid,name,utilization.gpu,utilization.memory,memory.used,memory.total,temperature.gpu,power.draw,power.limit,mig.mode.current \
    --format=csv,noheader,nounits >/dev/null 2>&1 || true
  timeout 2 nvidia-smi \
    --query-compute-apps=gpu_uuid,pid,process_name,used_gpu_memory \
    --format=csv,noheader,nounits >/dev/null 2>&1 || true
  timeout 2 sstat --allsteps --jobs 0 --parsable2 --noconvert --format=JobID,NTasks,AveCPU,AveRSS,MaxRSS,TRESUsageInAve >/dev/null 2>&1 || true
  awk '/^cpu /{print $2,$3,$4,$5}' /proc/stat >/dev/null 2>&1 || true
  printf '{"ts":%s,"tick":%d}\n' "$t0_ns" "$i" >"$tmp_meta"
  t1_ns="$(now_ns)"
  elapsed_ms=$(( (t1_ns - t0_ns) / 1000000 ))
  printf '%d\n' "$elapsed_ms" >>"$tick_times"
done
rm -f "$tmp_meta"

# 5. Optional 1-rep workload smoke (vllm-phase-eval.yaml + optional apptainer-overlay.yaml)
#    Waits for completion and inspects `stats --summary --by-phase --format json` plus real in-job cadence.
run_smoke_spec() {
  local label="$1"
  local spec_path="$2"
  shift 2
  local smoke_out="$out_dir/${label}_up.txt"
  local stats_json="$out_dir/${label}_stats.json"
  local meta_out="$out_dir/${label}_meta.json"
  local status="failed"
  local job_id=""
  local final_state=""
  if LM_EVAL_LIMIT="${LM_EVAL_LIMIT:-16}" WARMUP_MIN_S="${WARMUP_MIN_S:-12}" "$hpc_bin" up \
    -f "$spec_path" "$@" --detach >"$smoke_out" 2>&1; then
    job_id="$(grep -oE 'Submitted batch job [0-9]+' "$smoke_out" | head -n1 | grep -oE '[0-9]+' || true)"
    if [[ -n "$job_id" ]]; then
      final_state="$(wait_for_job "$job_id" "$smoke_timeout_s")"
      if "$hpc_bin" stats -f "$spec_path" --job-id "$job_id" --summary --by-phase --format json >"$stats_json" 2>"$out_dir/${label}_stats.err"; then
        status="$final_state"
      else
        status="stats_failed:${final_state}"
      fi
    else
      status="job_id_parse_failed"
    fi
  fi
  python3 -c '
import json, sys
payload = {
    "label": sys.argv[1],
    "spec": sys.argv[2],
    "status": sys.argv[3],
    "job_id": sys.argv[4],
    "final_state": sys.argv[5],
    "stats_json": sys.argv[6],
}
print(json.dumps(payload))
' "$label" "$spec_path" "$status" "$job_id" "$final_state" "$stats_json" >"$meta_out"
}

if (( skip_workload == 0 )); then
  if command -v "$hpc_bin" >/dev/null 2>&1; then
    run_smoke_spec "vllm_phase_eval_smoke" "$repo_root/scripts/benchmark/specs/vllm-phase-eval.yaml"
    if (( skip_apptainer == 0 )); then
      run_smoke_spec "apptainer_portability_smoke" "$repo_root/scripts/benchmark/specs/apptainer-overlay.yaml"
    fi
  fi
fi

hpc_ver="$("$hpc_bin" --version 2>/dev/null || echo unavailable)"

python3 - "$out_dir" "$hpc_ver" "$nvml_status" "$repo_root" <<'PY'
import datetime as dt
import json, math, sys
from pathlib import Path

out_dir = Path(sys.argv[1])
hpc_ver = sys.argv[2]
nvml_status = sys.argv[3]
repo_root = Path(sys.argv[4])

def pct_linear(vals, p):
    if not vals:
        return None
    s = sorted(float(v) for v in vals)
    if len(s) == 1:
        return round(s[0], 2)
    rank = (p / 100.0) * (len(s) - 1)
    lo, hi = int(math.floor(rank)), int(math.ceil(rank))
    return round(s[lo] + (rank - lo) * (s[hi] - s[lo]), 2)

gpu_lines = [l.strip() for l in (out_dir / "gpu_state.csv").read_text(encoding="utf-8").splitlines() if l.strip()]
gpu_rows = [[col.strip().lower() for col in line.split(",")] for line in gpu_lines]
persistence_enabled = bool(gpu_rows) and all(len(row) >= 4 and row[3] == "enabled" for row in gpu_rows)

rapl_probe = {}
if (out_dir / "rapl_probe.json").is_file():
    try:
        rapl_probe = json.loads((out_dir / "rapl_probe.json").read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        rapl_probe = {"available": False, "error": "invalid_json"}

acct_lines = [l.strip() for l in (out_dir / "acct_gather_energy_files.txt").read_text(encoding="utf-8").splitlines() if l.strip()]
has_acct_gpu = any("acct_gather_energy_gpu" in l for l in acct_lines)
scontrol_lines = [l.strip() for l in (out_dir / "scontrol_energy.txt").read_text(encoding="utf-8").splitlines() if l.strip()]
acct_energy_cfg = None
for line in scontrol_lines:
    if line.lower().startswith("acctgatherenergytype"):
        parts = line.split("=", 1)
        if len(parts) == 2:
            acct_energy_cfg = parts[1].strip()
acct_gpu_configured = bool(acct_energy_cfg and "gpu" in acct_energy_cfg.lower())

nvml_sum = {"status": nvml_status}
if nvml_status == "ok" and (out_dir / "nvml_cadence_summary.json").is_file():
    nvml_sum = {"status": "ok", **json.loads((out_dir / "nvml_cadence_summary.json").read_text(encoding="utf-8"))}

ticks_ms = [
    int(l.strip())
    for l in (out_dir / "sampler_tick_ms.txt").read_text(encoding="utf-8").splitlines()
    if l.strip().isdigit()
]

def inspect_smoke(label):
    meta_path = out_dir / f"{label}_meta.json"
    if not meta_path.is_file():
        return {"status": "skipped"}
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    stats_path = Path(meta.get("stats_json") or "")
    out = {
        "status": meta.get("status"),
        "job_id": meta.get("job_id") or None,
        "final_state": meta.get("final_state") or None,
    }
    if stats_path.is_file() and stats_path.stat().st_size > 0:
        try:
            st = json.loads(stats_path.read_text(encoding="utf-8"))
            summary = st.get("summary") or {}
            phases = st.get("phases") or {}
            phase_rows = phases.get("phases") or []
            cons = phases.get("conservation") or {}
            out["wall_seconds"] = summary.get("wall_seconds")
            out["coverage_ratio"] = summary.get("coverage_ratio")
            out["conserved_within_tolerance"] = cons.get("conserved_within_tolerance")
            out["phase_names"] = [r.get("name") for r in phase_rows]
            out["sub_interval_phases"] = [r.get("name") for r in phase_rows if r.get("sub_interval")]
            out["app_metrics_count"] = len(st.get("app_metrics") or [])
        except json.JSONDecodeError:
            out["stats_parse_error"] = True
    # Measure actual in-job gpu.jsonl inter-sample cadence by resolving submit_dir from the job record.
    jid = meta.get("job_id")
    if jid:
        specs_dir = repo_root / "scripts" / "benchmark" / "specs"
        gpu_jsonl = None
        for rec_path in (
            specs_dir / ".hpc-compose" / "jobs" / f"{jid}.json",
            Path.cwd() / ".hpc-compose" / "jobs" / f"{jid}.json",
        ):
            if rec_path.is_file():
                try:
                    rec = json.loads(rec_path.read_text(encoding="utf-8"))
                    sdir = rec.get("submit_dir")
                    if isinstance(sdir, str) and sdir:
                        cand = Path(sdir) / ".hpc-compose" / str(jid) / "metrics" / "gpu.jsonl"
                        if cand.is_file():
                            gpu_jsonl = cand
                            break
                except (OSError, json.JSONDecodeError):
                    pass
        if gpu_jsonl is None:
            for cand in (
                Path.cwd() / ".hpc-compose" / str(jid) / "metrics" / "gpu.jsonl",
                specs_dir / ".hpc-compose" / str(jid) / "metrics" / "gpu.jsonl",
            ):
                if cand.is_file():
                    gpu_jsonl = cand
                    break
        if gpu_jsonl is not None and gpu_jsonl.is_file():
            ts_vals = []
            for line in gpu_jsonl.read_text(encoding="utf-8", errors="replace").splitlines():
                if not line.strip():
                    continue
                try:
                    row = json.loads(line)
                    raw_ts = row.get("sampled_at")
                    if raw_ts:
                        t = dt.datetime.fromisoformat(str(raw_ts).replace("Z", "+00:00")).timestamp()
                        ts_vals.append(t)
                except Exception:
                    continue
            unique_ts = sorted(set(ts_vals))
            dts = [b - a for a, b in zip(unique_ts, unique_ts[1:]) if b > a]
            if dts:
                out["in_job_gpu_dt_p50_s"] = pct_linear(dts, 50)
                out["in_job_gpu_dt_p95_s"] = pct_linear(dts, 95)
                out["in_job_gpu_dt_max_s"] = round(max(dts), 3)
    return out

vllm_smoke = inspect_smoke("vllm_phase_eval_smoke")
apptainer_smoke = inspect_smoke("apptainer_portability_smoke")

p50_ms = pct_linear(ticks_ms, 50)
p95_ms = pct_linear(ticks_ms, 95)
max_ms = max(ticks_ms) if ticks_ms else None
# Conservatively require idle probe < 500ms p95 / < 700ms max (reserving headroom for in-job 8-CPU load
# and full write_metrics_meta forks), plus require in-job smoke overshoot <= 1.0s if observed.
in_job_ok = True
if vllm_smoke.get("in_job_gpu_dt_p95_s") is not None:
    in_job_ok = float(vllm_smoke["in_job_gpu_dt_p95_s"]) <= 6.0
use_1s = (p95_ms is not None and p95_ms < 500.0) and (max_ms is not None and max_ms < 700.0) and in_job_ok
recommended_arms = ["1s", "5s", "30s"] if use_1s else ["2s", "5s", "30s"]

report = {
    "mode": "live",
    "hpc_compose_version": hpc_ver,
    "checks": {
        "persistence_mode": {
            "pass": persistence_enabled,
            "raw": gpu_lines,
            "remediation": None if persistence_enabled else "Run: sudo nvidia-smi -pm 1",
        },
        "rapl_access": {
            **rapl_probe,
            "remediation": None if rapl_probe.get("available") else "Optional: grant read access via udev rule on /sys/class/powercap/intel-rapl:0/energy_uj (runner degrades gracefully if unavailable)",
        },
        "acct_gather_energy_gpu": {
            "plugin_installed": has_acct_gpu,
            "configured_in_slurm": acct_gpu_configured,
            "slurm_config_value": acct_energy_cfg,
            "available": has_acct_gpu and acct_gpu_configured,
            "files": acct_lines,
            "decision": (
                "include_in_fidelity"
                if (has_acct_gpu and acct_gpu_configured)
                else "omit_unconfigured_acct_gather_energy_gpu"
                if has_acct_gpu
                else "omit_missing_acct_gather_energy_gpu_plugin"
            ),
        },
        "nvml_1hz_cadence": nvml_sum,
        "sampler_tick_gate": {
            "samples": len(ticks_ms),
            "idle_probe_p50_ms": p50_ms,
            "idle_probe_p95_ms": p95_ms,
            "idle_probe_max_ms": max_ms,
            "in_job_smoke_p95_dt_s": vllm_smoke.get("in_job_gpu_dt_p95_s"),
            "safe_for_1s_arm": use_1s,
            "recommended_interval_arms": recommended_arms,
        },
        "vllm_phase_eval_smoke": vllm_smoke,
        "apptainer_portability_smoke": apptainer_smoke,
    },
}
report_path = out_dir / "pilot_report.json"
report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(json.dumps(report, indent=2))
PY
