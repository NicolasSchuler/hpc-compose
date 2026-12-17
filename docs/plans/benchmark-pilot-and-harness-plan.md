# Benchmark Pilot Pre-Check & Evaluation Harness Plan (`v0.5.0` Baseline)

This document specifies the pilot pre-check and repeatable campaign/analysis harness under `scripts/benchmark/` (plus targeted upgrades to `scripts/eval_baselines.py`) supporting the empirical evaluation and paper artifact of [icpe2027-artifact-plan.md](icpe2027-artifact-plan.md).

All specs use `hpc-compose` `v0.5.0`'s canonical `version: "2"` YAML grammar (`slurm:`, `runtime:`, `script:`, `prepare:`, `phases:`, `extract:`, `complete_on:`), and all Python scripts use **Python 3.11+ stdlib only** so they run cleanly on `lab-gpu-server`, macOS laptops, Docker containers, and inside the standalone reviewer artifact without external dependency friction.

---

## 1. Architecture & File Layout

```text
scripts/
├── eval_baselines.py                  # Gap-aware watchdog, edge-interpolated NVML truth, report.html inclusion parser, 3-part validity scorer
├── benchmark/
│   ├── pilot_preflight.sh             # 5-point lab-gpu-server pilot pre-check -> pilot_report.json
│   ├── load_generators.py             # Open-loop Poisson HTTP client, GPU load driver, sdiag diff (reset-aware), safe RAPL reader/watcher
│   ├── run_campaign.py                # Seeded randomized-block runner, truth/result capture, unified jobs export + SHA256SUMS sealing
│   ├── verify_integrity.py            # External RO-Crate 0.5 + on-disk SHA-256 validator & live 15-canary/2-boundary/tamper/drift auditor
│   ├── analyze_campaign.py            # Welch-t analysis -> Table 1, Table 2 (md+tex), phase_breakdown_data.json, paper_macros.tex
│   ├── plot_phase_breakdown.py        # Pure-Python deterministic 1-col SVG stacked phase chart (schema/design-tokens.json palette)
│   └── specs/
│       ├── perturbation-overhead.yaml
│       ├── perturbation-metrics-off.yaml
│       ├── energy-fidelity.yaml
│       ├── blackout-injection.yaml
│       ├── vllm-phase-eval.yaml
│       ├── apptainer-overlay.yaml
│       ├── interval-1s-overlay.yaml
│       ├── interval-2s-overlay.yaml
│       └── interval-30s-overlay.yaml
└── tests/
    ├── test_eval_baselines.py         # Unit tests for watchdog parity, edge-interpolated NVML, report.html inclusion parsing, validity rule
    └── test_benchmark_harness.py      # End-to-end tests: spec validation, load gen, blackout wrapper, sdiag/RAPL, live CLI canary+RO-Crate, pipeline->tables->SVG
```

---

## 2. Phase A — Five-Point `lab-gpu-server` Pilot Pre-Check (`scripts/benchmark/pilot_preflight.sh`)

Run before launching any full measured campaign (outputs `pilot_report.json`, even if an individual probe fails):

| # | Check | Mechanism | Decision Gate |
| :--- | :--- | :--- | :--- |
| **1** | **GPU persistence mode, state & RAPL access** | Query `nvidia-smi` (`persistence_mode`, `power.limit`, clocks, temp, driver) + safe `load_generators.py rapl-read` | Require `persistence_mode == Enabled` (`sudo nvidia-smi -pm 1`). Record whether `/sys/class/powercap/intel-rapl:0/energy_uj` is readable (runner degrades gracefully if root-only). |
| **2** | **Slurm `acct_gather_energy/gpu` availability** | Check `pacman -Ql slurm-llnl \| grep acct_gather_energy` and `scontrol show config` | Include `sacct ConsumedEnergyRaw` comparison only if packaged; otherwise cleanly omit when the plugin is unavailable. |
| **3** | **RTX 4090 NVML 1 Hz energy cadence** | Run `scripts/eval_baselines.py nvml-ref --duration 15 --interval 1.0` and `nvml-summary` (guarded so failure still emits `pilot_report.json`) | Confirm `nvmlDeviceGetTotalEnergyConsumption` advances smoothly at ~1 Hz. |
| **4** | **Sampler tick-duration gate (`1s` vs `2s`)** | Time 15 cycles of `timeout`-wrapped `squeue --steps`, two `nvidia-smi` queries, `sstat`, `awk /proc/stat`, and JSON write, **plus** measure actual in-job `gpu.jsonl` inter-sample cadence from Check #5 | Keep `1s,5s,30s` only if idle probe p95 `< 500 ms`, max `< 700 ms`, and in-job 5 s smoke p95 delta `<= 6.0 s`; otherwise select `2s,5s,30s`. |
| **5** | **1-rep real workload & Apptainer smoke** | Submit `vllm-phase-eval.yaml` and `apptainer-overlay.yaml`, wait for confirmed terminal `sacct` state, run `hpc-compose stats --summary --by-phase --format json` | Confirm 24 GiB VRAM fit, offline `/models` + `HF_HOME` cache mounting, non-sub-interval `warmup`/`eval` phases, app metrics, and `conservation.conserved_within_tolerance == true`. |

---

## 3. Phase B — Evaluation Harness & Scenario Protocols

### 3.1 Baselines, Edge-Interpolated NVML & Non-Tautological Comparison Gating (`scripts/eval_baselines.py`)
- `analyze_manual_gap_aware` resets idle watchdog streaks across excluded gaps (`dt_s > gap_threshold`) symmetrically with `analyze_manual_naive`.
- `nvml_ref_summary(path, start_s=..., end_s=...)` linearly interpolates cumulative `total_energy_mj` at `start_s` and `end_s` so clipping to the job's exact `[first_gpu_ts, last_gpu_ts]` window loses zero boundary energy.
- `extract_report_inclusions(report_html_path)` parses `<script id="hpc-report-data" type="application/json">` from `hpc-compose` `report.html` (or `diff --jobs --html`) to read real `run_inclusions[].included_by_default` (`DEFAULT_INCLUSION_MIN_COVERAGE = 0.95`).
- `score_validity_rule(...)` evaluates the three criteria independently without hardcoded tautologies:
  1. **Lower-bound soundness:** `reported_energy_j <= truth_energy_j + energy_tolerance_j`, where default `energy_tolerance_j = max_power_w * quantization_s` (450 J for 1 s integer-second timestamp quantization on a 450 W GPU).
  2. **Disclosure accuracy:** `abs(uncovered_s - injected_gap_s) <= expected_interval_s + sampler_timeout_s + 1.0`.
  3. **Pipeline comparison gate:** `excluded_by_pipeline` read directly from `hpc-compose`'s `report.html` `run_inclusions` (and `False` for standalone baseline scripts that have no comparison gate). Each method is scored with its own sampling interval (`1.0 s` for the 1 Hz manual loop vs. `interval_s` for `hpc-compose`).

### 3.2 Workload Drivers & Diagnostics (`scripts/benchmark/load_generators.py`)
- **`open-loop`:** Seeded Poisson arrival-rate non-streaming HTTP client against `/v1/completions` (pure `urllib.request` + `ThreadPoolExecutor`), discarding `--warmup-s`, logging per-request JSONL, summarizing total latency p50/p95/p99, `schedule_lag_p99_ms`, and `tok/s`, and appending wall-clock rows to `$HPC_COMPOSE_APP_METRICS_FILE`.
- **`gpu-load`:** Deterministic PyTorch CUDA GEMM driver (`steady`, `bursty` 7 s/6 s = 13 s, `transition` with `hang.flag` blackout toggle + `--simulate-only`).
- **`sdiag-diff`:** Space-padded Slurm `sdiag` RPC parser (`REQUEST_JOB_STEP_INFO ( 5003)`), parsing `Data since`, flagging UTC midnight / `slurmctld` resets (`counter_reset_detected`), isolating `sampler_step_rpcs_delta` (`REQUEST_JOB_STEP_INFO + REQUEST_JOB_STEP_CREATE`), and subtracting runner `squeue` poll counts from `net_rpc_count_delta`.
- **`rapl-read` & `rapl-watch`:** Permission-safe Intel RAPL reader (catches `PermissionError`/`OSError` on Linux 5.10+) and periodic watcher supporting multi-wraparound integration (`rapl_trace_energy_joules`).

### 3.3 Pinned `version: "2"` Benchmark Specs (`scripts/benchmark/specs/*.yaml`)
- `perturbation-overhead.yaml` & `perturbation-metrics-off.yaml`: `vLLM` (`/models/Qwen2.5-3B-Instruct` via `/models:ro`) + `open-loop` client, composed with `interval-{1s,2s,30s}-overlay.yaml`.
- `energy-fidelity.yaml`: Single-service CUDA container running `gpu-load` (`steady` / `bursty`), composed with interval overlays.
- `blackout-injection.yaml`: Single-service CUDA container mounting `${BLACKOUT_FLAG_DIR}:/blackout-flag` so `load_generators.py` toggles `/blackout-flag/hang.flag` directly visible to the host `PATH`-shadowed `nvidia-smi` wrapper hitting both `hpc-compose` and the paired manual 1 Hz loop.
- `vllm-phase-eval.yaml`: Coupled `vLLM` (CUDA-graph vs. `--enforce-eager`, `/models:ro`, `HF_HUB_OFFLINE=1`) + `lm-eval==0.4.8` client mounting both `/models:ro` (`tokenizer=$MODEL_NAME`) and `/hf-cache:ro` (`HF_HOME=/hf-cache`), executing a real `>=12 s` warm-up phase before emitting `{"phase":"warmup","event":"exit"}` / `{"phase":"eval","event":"enter"}` markers to `$HPC_COMPOSE_PHASE_FILE`, `complete_on: [client]`, `artifacts: { digests: true }`.
- `apptainer-overlay.yaml`: `extends: ./vllm-phase-eval.yaml` switching `runtime.backend: apptainer`.

### 3.4 Randomized-Block Runner, Post-Trial Capture & Unified Export (`scripts/benchmark/run_campaign.py`)
- Seeded randomized complete blocks across `--scenario {perturbation,fidelity,blackout,phase-eval,portability,all}` (`--pilot`, `--dry-run`, `--fast-interval {1s,2s}`, `--sign`, `--sign-key`, `--verify-key`).
- Confirmed terminal Slurm wait (`_wait_for_slurm_job` verifies `squeue` exit code + terminal `sacct` state, `scancel` on timeout, counts `squeue` polls).
- Post-trial `collect_and_score_trial_outputs(...)` copies `/hpc-compose/job/results/*` into `truth/<trial>/results/`, aligns edge-interpolated NVML truth and periodic RAPL traces to the job's exact `gpu.jsonl` `[start_s, end_s]` window, scores `manual.csv` under `TZ=UTC` at its true `1.0 s` interval, checks `blackout_observed_in_manual_csv`, and writes all summary fields into `campaign_manifest.json`.
- Exports all campaign jobs in one `hpc-compose jobs export -f scripts/benchmark/specs/vllm-phase-eval.yaml --jobs <ids> --out <dir>/archive --ro-crate --tarball --report [--sign]` call, runs `--verify` (passing `--verify-key` when signed) + `validate-ro-crate`, seals `truth/SHA256SUMS`, and writes top-level `campaign_SHA256SUMS` cross-binding manifest, truth, and archive checksums.

### 3.5 Integrity & RO-Crate Verification (`scripts/benchmark/verify_integrity.py`)
- **`validate-ro-crate`:** Validates RO-Crate 0.5 JSON-LD structure, re-hashes every on-disk `File` entity against both `SHA256SUMS` and entity `sha256` properties.
- **`canary-audit`:** Exercises live `hpc-compose jobs export`, `--verify`, and `diff --against-spec --fail-on-change --format json`, verifying all expected redacted files exist in the bundle, 15/15 in-policy canaries caught, 2/2 documented boundaries preserved, exact exit code `1` on 1-byte tamper, and exact exit code `1` + `"slurm.time"` in diff JSON on single-field spec drift.

---

## 4. Phase C — Deterministic Analysis & Phase-Breakdown SVG

- **`scripts/benchmark/analyze_campaign.py`:**
  - Smooth piecewise-linear `t_crit_95` (`df = 1..1000`), explicit range formatting for `n == 2`, conservative TOST (`alpha = 0.025` via 95% CI) equivalence tagging, Hedges' *g*.
  - Reads real `report.html` `run_inclusions` (or runs `diff --jobs --archive-root --html`) for Group A gating, reports Bound / Disclosure / Pipeline-Gated separately, supports Group B lifecycle rows (`--lifecycle-json`), and emits `table1.{json,md,tex}`, `table2.{json,md,tex}`, `phase_breakdown_data.json`, and `paper_macros.tex`.
  - Computes CI-verified within-tier whole-job vs. `eval`-only J/sample ranking contrasts (`welch_diff_ci95` excluding `0`).
- **`scripts/benchmark/plot_phase_breakdown.py`:**
  - Pure-Python byte-deterministic 1-column ACM SVG (`360 px` viewBox, Okabe-Ito WCAG 2.1 AA palette from [schema/design-tokens.json](../../schema/design-tokens.json), 45° diagonal hatch for `(unattributed)`, 95% CI whiskers, compact `CG` vs. `Eager` callout box safe up to 5-digit J/sample values).
