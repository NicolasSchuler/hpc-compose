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
  python3 "$repo_root/scripts/benchmark/pilot_report.py" dry-run \
    --out "$out_dir/pilot_report.json" \
    --hpc-bin "$hpc_bin"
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
    python3 "$repo_root/scripts/benchmark/pilot_report.py" now-ns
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
  python3 "$repo_root/scripts/benchmark/pilot_report.py" write-smoke-meta \
    --label "$label" \
    --spec "$spec_path" \
    --status "$status" \
    --job-id "$job_id" \
    --final-state "$final_state" \
    --stats-json "$stats_json" \
    --out "$meta_out"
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

python3 "$repo_root/scripts/benchmark/pilot_report.py" summarize \
  --out-dir "$out_dir" \
  --hpc-version "$hpc_ver" \
  --nvml-status "$nvml_status" \
  --repo-root "$repo_root"
