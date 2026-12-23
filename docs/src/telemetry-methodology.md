# Telemetry methodology

This reference documents how `hpc-compose` measures CPU/GPU utilization, calculates telemetry uptime and energy, attributes GPU processes to services, classifies idle resources, and computes statistics in offline HTML/SVG reports.

For day-to-day commands and watch shortcuts, see [Monitoring and reports](runtime-observability.md).

## Telemetry uptime, gaps, and evidence classes

For a picture of a gap and the `≥` it produces, see
[Read the run receipt](run-receipt.md).

Every GPU and CPU sampler tick appends a health record to `<runtime-root>/<job-id>/metrics/coverage.jsonl` (`ts`, `collector`, `scope`, `expected_nodes`, `observed_nodes`, `degraded`, `reason`).

- **Past and current gaps are reported separately.** If the sampler ever missed a node, the run stays marked as degraded (`coverage.degraded` and the `degraded_ticks` counter in `meta.json`), even if later samples are fine. `status`, `stats` and `debug` also show `currently_degraded`, which is true while one of a collector's last three samples missed part of the allocation:
  - A current gap prints `TELEMETRY DEGRADED` (and raises attention reason `coverage_degraded` while the job runs).
  - An earlier gap that has recovered prints `TELEMETRY GAPS` (informational reason `coverage_interrupted_earlier`, so a finished job still reports `completed`).
- **Node-time weighting (`coverage_ratio`):** Telemetry uptime is computed in node-time (`observed_seconds` / (`observed_seconds + uncovered_seconds`)), so a stretch where 1 of 2 nodes reported counts as 50% observed.
- **Stall / gap clipping:** Each sample counts for at most one sampler interval. If the next reading from the same collector or device arrives more than two intervals later, only the first interval is credited and the rest counts as unobserved — GPU energy and idle GPU time are never interpolated across stalls.
- **Malformed JSONL tolerance:** Corrupted or truncated final JSONL lines increment `skipped_jsonl_lines` while preserving valid rows on both sides. Under `--window`, `parsed_jsonl_lines` counts valid rows inside the window while retaining edge-crossing neighbor samples for accurate interval integration.

| `allocation_evidence` | Meaning | How totals render |
| --- | --- | --- |
| `complete` | Every expected node was observed across the entire run. | Exact value. |
| `lower_bound` | Every expected node was observed, but one or more gaps/stalls occurred. | Prefixed with `≥` (`lower bound, telemetry uptime …`). |
| `partial_node_scope` | Telemetry never covered all allocated nodes. | `not stated (allocation only partly observed)` in text; `—` in reports. |

Scheduler timestamps pulled from `squeue`, `sacct`, and `sstat` are always queried with `TZ=UTC` and `SLURM_TIME_FORMAT=%Y-%m-%dT%H:%M:%SZ` so they align cleanly with UTC sampler timestamps regardless of login-node timezone.

## GPU energy, MIG, AMD ROCm, and `sstat`

- **Trapezoidal energy integration:** `stats --summary` integrates per-GPU power draw (`gpu_energy_joules`, `gpu_energy_wh`, `gpu_power_mean_w`) using the trapezoidal rule while excluding `coverage.jsonl` outages (`outage_excluded` in `gpu_energy_basis`).
- **Physical-board power deduplication (MIG):** When NVIDIA MIG slices (`device_kind: "mig"`) appear alongside their parent physical board in `gpu.jsonl`, slice rows are skipped for power integration so board wattage is counted once per physical GPU.
- **AMD ROCm:** Uses `amd-smi` (falling back to `rocm-smi`) normalized into the same `gpu.jsonl` schema.
- **Time-bounded sampling & final flush:** Every sampler tick runs under a timeout (recording `"sampler_timeout"` in `coverage.jsonl` rather than hanging the job). During `cleanup()`, the sampler takes one final time-bounded synchronous sample before exiting so the tail between the last tick and job exit is captured.
- **Multi-node fan-out fallback:** Multi-node sampling fans out across allocated nodes via `srun`; if `srun` fails for a tick, the sampler falls back to the batch node and marks that tick degraded rather than dropping all data.
- **Why `gpu.jsonl` is preferred over `sstat` for GPUs:** Live per-step GPU metrics from `sstat` require the cluster's NVML `acct_gather` plugin, which most sites do not enable. Reliable GPU telemetry comes from `nvidia-smi` / `amd-smi` / `rocm-smi` (`gpu.jsonl`).
- **Slurm accounting (`stats --accounting`):** `allocated_cpu_hours` measures reserved capacity (e.g., 8 CPUs × 1 min = 480 allocated CPU-seconds), while `total_cpu_hours` reflects Slurm `TotalCPU` when reported. Memory byte-seconds are labeled allocation-based because Slurm accounting does not uniformly report true resident memory-seconds.

## Sampled host CPU utilization (`/proc/stat`)

The Linux `cpu` collector writes one `cpu.jsonl` row per node per interval:

- `cpu_util_pct`: aggregate busy percentage (0–100) computed from the delta between consecutive `/proc/stat` `cpu` lines (previous counters are saved per node so sampling requires no extra sleep).
- `core_count`: logical core count from `/proc/stat`.
- `loadavg_1m`: 1-minute load average from `/proc/loadavg`.

**First-sample caveat:** Because the first sample on a node has no prior counter snapshot to diff against, its `cpu_util_pct` is `null`; utilization appears from the second sample onward.

## Per-service GPU attribution (Linux cgroups)

Because each service runs as its own Slurm job step, GPU processes can often be attributed back to their owning service in two stages:

1. **Sample time (inside the job):** For each observed GPU process, the sampler captures `/proc/<pid>/cgroup` and `SLURM_PROCID`/`SLURM_LOCALID` from `/proc/<pid>/environ`, alongside the live step-ID map from `squeue` (`steps.jsonl`).
2. **Read time (`hpc-compose stats`):** Parses both **cgroup v2** (`slurmstepd.scope/job_<id>/step_<sid>`) and **cgroup v1** (`/slurm/uid_<uid>/job_<id>/step_<sid>`) paths to map each process to its service. A device row in `gpu.jsonl` receives a `service` label only when **every** process on that GPU UUID resolves unanimously to the same service.

The attribution policy is **null, never guess**. `service`, `rank`, and `local_rank` remain `null` when:

- a GPU is shared by multiple services, another job's process, or an unresolved process;
- the cgroup layout is unrecognized (non-cgroup `proctrack` plugins, or Slurm `26.05+` default SLUID cgroup paths without `CgroupJobIdPaths=yes` in `cgroup.conf`), or `squeue` was unavailable;
- the process belongs to a non-service step (such as the sampler's own `srun` fan-out);
- the GPU is partitioned with **NVIDIA MIG** (per-process MIG attribution is out of scope);
- the PID exited between `nvidia-smi` and `/proc/<pid>` inspection, or the job ran in local mode (no Slurm steps).

`rank` and `local_rank` are populated only for services with distributed placement. Attribution works uniformly across `pyxis`, `apptainer`, `singularity`, and `host` backends because all run inside their Slurm step cgroup with host-visible PIDs.

## Idle resource watchdog rules

The opt-in, warn-only watchdog evaluates sustained windows (after `RUNNING`, grace period, and full window coverage across all expected nodes):

- **GPU:** Uses `utilization_gpu` and VRAM residency (`memory_used_mib / memory_total_mib`; `utilization_memory` is memory bandwidth and is intentionally excluded). Low compute + low VRAM → `idle`; low compute + high VRAM → `resident_idle`.
- **CPU:** Uses `cpu_util_pct` and step RSS (`slurm.jsonl`) relative to `AllocTRES` memory when both are present. Low CPU + low memory → `wrapper_stuck`; low CPU + high RSS → `io_wait_like` (degrades to compute-only with an explicit note when RSS/allocation memory is absent).
- Any telemetry gap inside the evaluation window yields `unavailable` rather than an allocation-wide idle warning.

## Phase accounting and conservation

When `stats --by-phase` evaluates `slurm.phases` (or canonical fallback phases), power integration clips intervals at phase boundaries:

- Phases with `expect_idle: [gpu]` split idle time into `declared_idle_gpu_seconds` and `undeclared_idle_gpu_seconds` and suppress idle warnings during that phase.
- Phases shorter than one sampler interval are flagged `sub_interval` with energy withheld (`— (<5s)`) rather than estimated.
- Disjoint `"main"` phases plus `(unattributed)`, withheld sub-interval energy, and partial-telemetry residuals must sum to the job total; `conservation: ok` (or `residual`) verifies that invariant.
- In `watch`, whole-run live p95 and peak are computed over every sampler tick rather than compacted chart columns (past ~260,000 ticks per series, percentile sampling reads every other tick and displays `p95≈`).

## Report verification, statistics, and print sizing

### Single-run report (`stats --html` / `--svg`)

- **Browser cross-check pill:** Recomputes GPU energy, idle GPU time, GPU utilization, and telemetry uptime in the browser from the embedded raw samples and verifies agreement with `hpc-compose stats` (`✓ Cross-checked`, `✗ browser ≠ Rust integrator`, or `○ self-check skipped`).
- **Time-weighted vs. sample percentiles:** Summary tiles report time-weighted statistics (`mean · p95`), while chart headers show unweighted sample percentiles (`samples: p50 · p95 · peak`), so the two p95 values can differ on irregular intervals.
- **Windowing (`--window`):** Keeps all timestamps on the whole-run clock (`window +00:50–+02:40`). A window entirely inside a telemetry gap reports *"No telemetry during these Ns"* rather than zeros.
- **Privacy & path safety:** Live `stats --html` (without `--archive-root`) uses the same node/user pseudonymization as `jobs export` and never embeds temporary or machine-local paths. Log excerpts are strictly confined to files inside the bundle directory.

### Multi-run comparison report (`diff --jobs … --html` / `--svg`)

- **Default run inclusion:** A run is excluded by default if it did not complete, if telemetry covered only part of its nodes, or if its unrounded telemetry uptime is below `95%` (or unknown). Runs with ≥ 95% uptime and gaps still count with `≥` lower-bound totals.
- **Deterministic reference level:** Differences are always measured against the lowest factor level with at least one counted run (numeric order when all levels parse as numbers, otherwise lexicographical), independent of `--jobs` argument order.
- **Verdict & confidence intervals:**
  - **≥ 3 counted runs per level:** Reports the 95% confidence interval using **Welch's t-interval**. Percentage-change CIs scale the Welch absolute-difference bounds by the observed reference mean (ignoring denominator variance of the reference mean; native-unit bounds carry the exact Welch t-interval, and percentage metrics report percentage points).
  - **2 counted runs:** Reports the observed range and states how many more runs are needed for a 95% CI.
- **Uncontrolled confounders:** Differences in GPU model, driver, kernel, Slurm, runtime version, or other recorded fields are flagged directly in the verdict sentence and listed below. Measurement-quality differences trigger a confounder note only beyond explicit tolerances: unobserved tail `> max(2 × interval, 1% of wall time)`, uptime delta `> 5` percentage points, skipped JSONL lines `> 0.1%`, or degraded time `> 5%` of wall time (unknown values always flag).
- **Interactive exploration:** Unticking runs in the browser recomputes verdicts and charts with the same algorithm as `hpc-compose diff` and marks the page `◐ exploratory selection`; the exported default paper figure always reflects the default counted set.
- **Publication SVG sizing:** The default comparison SVG is `720` user units wide, sized to print `178 mm` wide (standard two-column paper width, `7.0–9.8 pt` text); a compact one-column figure (`85 mm` wide, `7.1–9.9 pt` text, without trace panels) is available in **Print Preview → Print & export**. Both `--html` and `--svg` generated in one command share a single dataset digest and deterministic output bytes.

## Related Docs

- [Monitoring and reports](runtime-observability.md)
- [JSON output](json-output-stability.md)
- [Compare runs](compare-runs.md)
- [Save and resume](artifacts-and-resume.md)
- [Glossary](glossary.md)
