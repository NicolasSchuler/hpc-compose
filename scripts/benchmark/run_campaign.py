#!/usr/bin/env python3
"""Seeded randomized-block benchmark campaign runner for hpc-compose (v0.5.0).

Executes randomized complete blocks across evaluation scenarios:
  - perturbation : open-loop vLLM serving overhead across sampling intervals + off + manual loop
  - fidelity     : steady and bursty GPU compute vs. 1 Hz NVML cumulative energy truth
  - blackout     : synchronized host+sampler nvidia-smi blackout during active->idle load transition
  - phase-eval   : coupled vLLM (CUDA-graph vs. eager) + lm-eval across short and long tiers
  - breakeven    : 500-sample GSM8K coupled vLLM (CUDA-graph vs. eager) in alternating blocks
  - portability  : Pyxis vs. Apptainer execution of the phase-eval workload in alternating blocks

Post-trial processing copies `/hpc-compose/job/results/*` into `truth/<trial>/results/`, computes
job-window-aligned edge-interpolated NVML truth energy, scores paired 1 Hz `manual.csv` baselines
with `TZ=UTC` and their true 1 s cadence, exports all jobs in one unified `hpc-compose jobs export`
call, verifies the bundle and RO-Crate 1.1 (Process Run Crate 0.5) metadata, and seals
`truth/SHA256SUMS` + top-level `campaign_SHA256SUMS`.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import itertools
import json
import os
import random
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
BENCHMARK_DIR = Path(__file__).resolve().parent
SPECS_DIR = BENCHMARK_DIR / "specs"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))
if str(BENCHMARK_DIR) not in sys.path:
    sys.path.insert(0, str(BENCHMARK_DIR))

import eval_baselines  # noqa: E402  # standalone scripts directory added to sys.path above
import load_generators  # noqa: E402  # standalone benchmark directory added to sys.path above
import verify_integrity  # noqa: E402  # standalone benchmark directory added to sys.path above

_SUBMITTED_JOB_RE = re.compile(r"Submitted batch job\s+(\d+)")
_TERMINAL_SLURM_STATES = (
    "COMPLETED",
    "FAILED",
    "CANCELLED",
    "TIMEOUT",
    "OUT_OF_MEMORY",
    "NODE_FAIL",
    "PREEMPTED",
    "BOOT_FAIL",
    "DEADLINE",
)


def _interval_spec_files(base_spec: Path, interval_s: int) -> list[str]:
    if interval_s == 5:
        return [str(base_spec)]
    overlay = SPECS_DIR / f"interval-{interval_s}s-overlay.yaml"
    return [str(base_spec), str(overlay)]


def build_trial_schedule(
    *,
    scenarios: Sequence[str],
    seed: int = 2027,
    pilot: bool = False,
    fast_interval: str = "1s",
) -> list[dict[str, Any]]:
    """Builds a deterministic seeded randomized-complete-block schedule."""
    rng = random.Random(seed)
    fast_s = 1 if fast_interval == "1s" else 2
    trials: list[dict[str, Any]] = []

    if "perturbation" in scenarios:
        n_blocks = 1 if pilot else 5
        arms = [
            ("off", False, None, False),
            ("manual_loop", False, None, True),
            ("30s", True, 30, False),
            ("5s", True, 5, False),
            (fast_interval, True, fast_s, False),
        ]
        for blk in range(1, n_blocks + 1):
            order = list(arms)
            rng.shuffle(order)
            for arm_name, metrics_on, interval_s, manual_loop in order:
                if metrics_on and interval_s is not None:
                    spec_files = _interval_spec_files(SPECS_DIR / "perturbation-overhead.yaml", interval_s)
                else:
                    spec_files = [str(SPECS_DIR / "perturbation-metrics-off.yaml")]
                trials.append(
                    {
                        "trial_id": f"perturbation-b{blk}-{arm_name}",
                        "scenario": "perturbation",
                        "block": blk,
                        "arm": arm_name,
                        "spec_files": spec_files,
                        "metrics_enabled": metrics_on,
                        "interval_s": interval_s,
                        "run_nvml_ref": False,  # Disabled during perturbation runs to prevent observer confound.
                        "run_manual_loop": manual_loop,
                        "run_sdiag": True,
                        "run_rapl": False,
                        "inject_blackout_s": None,
                        "env": {
                            "WARMUP_S": "10" if pilot else "20",
                            "MEASURE_S": "30" if pilot else "90",
                            "RUN_SEED": str(seed + blk),
                        },
                    }
                )

    if "fidelity" in scenarios:
        n_blocks = 1 if pilot else 3
        cells = [(mode, iv) for mode in ("steady", "bursty") for iv in (fast_s, 5, 30)]
        for blk in range(1, n_blocks + 1):
            order = list(cells)
            rng.shuffle(order)
            for mode, iv in order:
                trials.append(
                    {
                        "trial_id": f"fidelity-b{blk}-{mode}-{iv}s",
                        "scenario": "fidelity",
                        "block": blk,
                        "arm": f"{mode}_{iv}s",
                        "load_mode": mode,
                        "spec_files": _interval_spec_files(SPECS_DIR / "energy-fidelity.yaml", iv),
                        "metrics_enabled": True,
                        "interval_s": iv,
                        "run_nvml_ref": True,
                        "run_manual_loop": True,
                        "run_sdiag": False,
                        "run_rapl": False,
                        "inject_blackout_s": None,
                        "env": {
                            "LOAD_MODE": mode,
                            "DURATION_S": "40" if pilot else "120",
                            "ACTIVE_S": "7",
                            "IDLE_S": "6",
                        },
                    }
                )

    if "blackout" in scenarios:
        n_blocks = 1 if pilot else 5
        gaps = (30,) if pilot else (30, 120)
        for blk in range(1, n_blocks + 1):
            order = list(gaps)
            rng.shuffle(order)
            for gap_s in order:
                # Transition active->idle EARLY inside the blackout (first ~20% of gap) so naive
                # trapezoidal bridging over-estimates energy and violates lower-bound soundness.
                dur_s = 90 if gap_s == 30 else 240
                b_start_s = 25 if gap_s == 30 else 45
                trans_s = 30 if gap_s == 30 else 65
                trials.append(
                    {
                        "trial_id": f"blackout-b{blk}-gap{gap_s}s",
                        "scenario": "blackout",
                        "block": blk,
                        "arm": f"blackout_{gap_s}s",
                        "spec_files": [str(SPECS_DIR / "blackout-injection.yaml")],
                        "metrics_enabled": True,
                        "interval_s": 5,
                        "run_nvml_ref": True,
                        "run_manual_loop": True,
                        "run_sdiag": False,
                        "run_rapl": False,
                        "inject_blackout_s": gap_s,
                        "env": {
                            "DURATION_S": str(dur_s),
                            "TRANSITION_AT_S": str(trans_s),
                            "BLACKOUT_START_S": str(b_start_s),
                            "BLACKOUT_DURATION_S": str(gap_s),
                        },
                    }
                )

    if "phase-eval" in scenarios:
        n_blocks = 1 if pilot else 5
        cells = [
            (tier, mode)
            for tier in ("short", "long")
            for mode in ("cuda_graph", "enforce_eager")
        ]
        for blk in range(1, n_blocks + 1):
            order = list(cells)
            rng.shuffle(order)
            for tier, mode in order:
                limit = ("20" if pilot else "25") if tier == "short" else ("40" if pilot else "80")
                trials.append(
                    {
                        "trial_id": f"phase-eval-b{blk}-{tier}-{mode}",
                        "scenario": "phase-eval",
                        "block": blk,
                        "arm": f"{tier}_{mode}",
                        "duration_tier": tier,
                        "serving_mode": mode,
                        "spec_files": [str(SPECS_DIR / "vllm-phase-eval.yaml")],
                        "metrics_enabled": True,
                        "interval_s": 5,
                        "run_nvml_ref": True,
                        "run_manual_loop": False,
                        "run_sdiag": False,
                        "run_rapl": True,
                        "inject_blackout_s": None,
                        "env": {
                            "TASKS": "gsm8k",
                            "VLLM_SERVING_MODE": mode,
                            "LM_EVAL_LIMIT": limit,
                            "LM_EVAL_CONCURRENT": "1",
                            "WARMUP_MIN_S": "12",
                        },
                    }
                )

    if "breakeven" in scenarios:
        n_blocks = 1 if pilot else 3
        limit = "40" if pilot else "500"
        for blk in range(1, n_blocks + 1):
            # Alternate serving mode order across blocks to prevent run-order / thermal confound:
            # b1: cuda_graph -> enforce_eager; b2: enforce_eager -> cuda_graph; b3: cuda_graph -> enforce_eager.
            modes = (
                ("cuda_graph", "enforce_eager")
                if blk % 2 == 1
                else ("enforce_eager", "cuda_graph")
            )
            for mode in modes:
                trials.append(
                    {
                        "trial_id": f"breakeven-b{blk}-{mode}",
                        "scenario": "breakeven",
                        "block": blk,
                        "arm": f"breakeven_{mode}",
                        "duration_tier": "breakeven",
                        "serving_mode": mode,
                        "eval_samples": int(limit),
                        "spec_files": [str(SPECS_DIR / "vllm-phase-eval.yaml")],
                        "metrics_enabled": True,
                        "interval_s": 5,
                        "run_nvml_ref": True,
                        "run_manual_loop": False,
                        "run_sdiag": False,
                        "run_rapl": True,
                        "inject_blackout_s": None,
                        "env": {
                            "TASKS": "gsm8k",
                            "VLLM_SERVING_MODE": mode,
                            "LM_EVAL_LIMIT": limit,
                            "LM_EVAL_CONCURRENT": "1",
                            "WARMUP_MIN_S": "12",
                        },
                    }
                )

    if "portability" in scenarios:
        n_blocks = 1 if pilot else 3
        for blk in range(1, n_blocks + 1):
            # Alternate backend order across blocks to eliminate run-order / cache-warming confound:
            # b1: pyxis -> apptainer; b2: apptainer -> pyxis; b3: pyxis -> apptainer.
            order = (
                (("pyxis", "vllm-phase-eval.yaml"), ("apptainer", "apptainer-overlay.yaml"))
                if blk % 2 == 1
                else (("apptainer", "apptainer-overlay.yaml"), ("pyxis", "vllm-phase-eval.yaml"))
            )
            for backend, spec_name in order:
                trials.append(
                    {
                        "trial_id": f"portability-b{blk}-{backend}",
                        "scenario": "portability",
                        "block": blk,
                        "arm": backend,
                        "backend": backend,
                        "spec_files": [str(SPECS_DIR / spec_name)],
                        "metrics_enabled": True,
                        "interval_s": 5,
                        "run_nvml_ref": False,
                        "run_manual_loop": False,
                        "run_sdiag": False,
                        "run_rapl": False,
                        "inject_blackout_s": None,
                        "env": {
                            "TASKS": "gsm8k",
                            "VLLM_SERVING_MODE": "cuda_graph",
                            "LM_EVAL_LIMIT": "16" if pilot else "25",
                            "LM_EVAL_CONCURRENT": "1",
                            "WARMUP_MIN_S": "12",
                        },
                    }
                )

    return trials


def _capture_text(cmd: list[str]) -> str:
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    return proc.stdout if proc.returncode == 0 else proc.stderr


def _write_blackout_wrapper(wrapper_dir: Path, hang_flag: Path) -> Path:
    """Creates a PATH-shadowed `nvidia-smi` hanging while `hang_flag` exists."""
    wrapper_dir.mkdir(parents=True, exist_ok=True)
    real_nvsmi = shutil.which("nvidia-smi") or "/usr/bin/nvidia-smi"
    script = wrapper_dir / "nvidia-smi"
    script.write_text(
        "#!/usr/bin/env bash\n"
        f"if [[ -f {shlex.quote(str(hang_flag))} ]]; then\n"
        "  sleep 30\n"
        "  exit 124\n"
        "fi\n"
        f"exec {shlex.quote(real_nvsmi)} \"$@\"\n",
        encoding="utf-8",
    )
    script.chmod(0o755)
    return script


def _resolve_job_metadata_dir(primary_spec: Path, work_dir: Path, job_id: str) -> Path | None:
    """Resolves `<submit_dir>/.hpc-compose/<job_id>` using the job record when available."""
    record_candidates = [
        primary_spec.parent / ".hpc-compose" / "jobs" / f"{job_id}.json",
        work_dir / ".hpc-compose" / "jobs" / f"{job_id}.json",
    ]
    for record_path in record_candidates:
        if not record_path.is_file():
            continue
        try:
            rec = json.loads(record_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        submit_dir = rec.get("submit_dir")
        if isinstance(submit_dir, str) and submit_dir:
            candidate = Path(submit_dir) / ".hpc-compose" / str(job_id)
            if candidate.is_dir():
                return candidate
    for fallback in (
        work_dir / ".hpc-compose" / str(job_id),
        primary_spec.parent / ".hpc-compose" / str(job_id),
    ):
        if fallback.is_dir():
            return fallback
    return None


def _wait_for_slurm_job(
    job_id: str,
    *,
    poll_s: float = 3.0,
    timeout_s: float = 2700.0,
) -> tuple[str, int]:
    """Waits until `job_id` reaches a confirmed terminal `sacct` state; cancels on timeout.

    Returns `(final_state, squeue_poll_count)` so controller RPC measurements can account
    for runner polling overhead cleanly.
    """
    deadline = time.monotonic() + timeout_s
    squeue_polls = 0
    while time.monotonic() < deadline:
        proc = subprocess.run(
            ["squeue", "--noheader", "--jobs", job_id, "--format=%T"],
            capture_output=True,
            text=True,
            check=False,
        )
        squeue_polls += 1
        if proc.returncode != 0:
            time.sleep(poll_s)
            continue
        state = proc.stdout.strip()
        if not state:
            acct = subprocess.run(
                ["sacct", "-n", "-X", "-j", job_id, "--format=State", "--parsable2"],
                capture_output=True,
                text=True,
                check=False,
            )
            if acct.returncode == 0 and acct.stdout.strip():
                final = acct.stdout.strip().splitlines()[0].strip().split()[0]
                if any(final.startswith(term) for term in _TERMINAL_SLURM_STATES):
                    return final, squeue_polls
        time.sleep(poll_s)
    subprocess.run(["scancel", job_id], capture_output=True, text=True, check=False)
    return "WAIT_TIMEOUT", squeue_polls


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def seal_truth_checksums(truth_dir: Path) -> Path:
    """Writes a deterministic SHA256SUMS covering every out-of-band truth file."""
    sums_path = truth_dir / "SHA256SUMS"
    lines: list[str] = []
    for path in sorted(truth_dir.rglob("*")):
        if not path.is_file() or path == sums_path:
            continue
        rel = path.relative_to(truth_dir).as_posix()
        lines.append(f"{_sha256_file(path)}  {rel}\n")
    sums_path.write_text("".join(lines), encoding="utf-8")
    return sums_path


def seal_campaign_checksums(out_dir: Path) -> Path:
    """Writes top-level `campaign_SHA256SUMS` cross-binding manifest, truth, and archive checksums."""
    sums_path = out_dir / "campaign_SHA256SUMS"
    targets = [
        out_dir / "campaign_manifest.json",
        out_dir / "truth" / "SHA256SUMS",
        out_dir / "archive" / "SHA256SUMS",
    ]
    lines: list[str] = []
    for path in targets:
        if path.is_file():
            rel = path.relative_to(out_dir).as_posix()
            lines.append(f"{_sha256_file(path)}  {rel}\n")
    sums_path.write_text("".join(lines), encoding="utf-8")
    return sums_path


def _inspect_gpu_jsonl_window(gpu_jsonl_path: Path) -> dict[str, Any]:
    """Extracts exact `[start_s, end_s]` window and measured inter-sample cadence from `gpu.jsonl`."""
    if not gpu_jsonl_path.is_file():
        return {"window_start_s": None, "window_end_s": None, "dt_mean_s": None, "dt_p95_s": None, "sample_ticks": 0}
    ts_vals: list[float] = []
    for line in gpu_jsonl_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        raw_ts = row.get("sampled_at") or row.get("ts")
        if raw_ts is None:
            continue
        ts = eval_baselines.parse_timestamp_seconds(str(raw_ts), naive_tz=dt.UTC)
        if ts is not None:
            ts_vals.append(ts)
    unique_ts = sorted(set(ts_vals))
    if not unique_ts:
        return {"window_start_s": None, "window_end_s": None, "dt_mean_s": None, "dt_p95_s": None, "sample_ticks": 0}
    dts = [b - a for a, b in itertools.pairwise(unique_ts) if b > a]
    dt_mean = (sum(dts) / len(dts)) if dts else None
    dt_p95 = load_generators.percentile(dts, 95.0) if dts else None
    return {
        "window_start_s": round(unique_ts[0], 3),
        "window_end_s": round(unique_ts[-1], 3),
        "dt_mean_s": round(dt_mean, 3) if dt_mean is not None else None,
        "dt_p95_s": round(dt_p95, 3) if dt_p95 is not None else None,
        "sample_ticks": len(unique_ts),
    }


def collect_and_score_trial_outputs(
    trial: dict[str, Any],
    *,
    t_dir: Path,
    job_metadata_dir: Path | None,
    manual_interval_s: float = 1.0,
) -> dict[str, Any]:
    """Copies container results into `truth/<trial>/results/` and computes window-aligned truth & baselines."""
    results_dst = t_dir / "results"
    results_dst.mkdir(parents=True, exist_ok=True)
    copied_results: list[str] = []

    if job_metadata_dir is not None:
        payload_dir = job_metadata_dir / "artifacts" / "payload"
        for candidate_dir in (
            job_metadata_dir / "results",
            payload_dir,
        ):
            if candidate_dir.is_dir():
                for src in sorted(candidate_dir.rglob("*")):
                    if not src.is_file():
                        continue
                    rel = src.relative_to(candidate_dir)
                    if candidate_dir == payload_dir and rel.parts and rel.parts[0] == "results":
                        rel = Path(*rel.parts[1:])
                    if not rel.parts:
                        continue
                    dst = results_dst / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    if not dst.exists():
                        shutil.copy2(src, dst)
                    copied_results.append(rel.as_posix())

    # 1. Perturbation open-loop latency summary (if present in copied results or t_dir/results)
    latency_summary: dict[str, Any] | None = None
    for lat_cand in (results_dst / "latency_summary.json", t_dir / "latency_summary.json"):
        if lat_cand.is_file():
            try:
                latency_summary = json.loads(lat_cand.read_text(encoding="utf-8"))
                # Ensure canonical copy directly in t_dir/results/latency_summary.json
                if lat_cand != results_dst / "latency_summary.json":
                    shutil.copy2(lat_cand, results_dst / "latency_summary.json")
                break
            except json.JSONDecodeError:
                pass

    # 2. Schedule JSON from gpu-load (fidelity / blackout)
    schedule_info: dict[str, Any] | None = None
    sched_file = results_dst / "schedule.json"
    if sched_file.is_file():
        try:
            schedule_info = json.loads(sched_file.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            pass

    # 3. Telemetry window from hpc-compose gpu.jsonl (or fallback to schedule.json window)
    gpu_jsonl = (job_metadata_dir / "metrics" / "gpu.jsonl") if job_metadata_dir is not None else None
    gpu_win = _inspect_gpu_jsonl_window(gpu_jsonl) if gpu_jsonl is not None else {
        "window_start_s": None, "window_end_s": None, "dt_mean_s": None, "dt_p95_s": None, "sample_ticks": 0
    }
    win_start = gpu_win["window_start_s"]
    win_end = gpu_win["window_end_s"]
    if win_start is None and isinstance(schedule_info, dict):
        win_start = schedule_info.get("started_unix")
        win_end = schedule_info.get("finished_unix")

    # 4. Edge-interpolated NVML reference truth aligned to [win_start, win_end]
    nvml_summary: dict[str, Any] | None = None
    nvml_path = t_dir / "nvml_ref.jsonl"
    if nvml_path.is_file() and nvml_path.stat().st_size > 0:
        nvml_summary = eval_baselines.nvml_ref_summary(nvml_path, start_s=win_start, end_s=win_end)
        (t_dir / "nvml_truth_summary.json").write_text(
            json.dumps(nvml_summary, indent=2) + "\n", encoding="utf-8"
        )

    # 5. Paired manual.csv baseline analysis (UTC naive timestamps, true 1 Hz manual cadence)
    manual_naive: dict[str, Any] | None = None
    manual_gap_aware: dict[str, Any] | None = None
    blackout_observed_in_manual: bool | None = None
    manual_csv = t_dir / "manual.csv"
    if manual_csv.is_file() and manual_csv.stat().st_size > 0:
        samples = eval_baselines.load_nvidia_smi_csv(manual_csv, naive_tz=dt.UTC)
        if win_start is not None and win_end is not None:
            clipped = [s for s in samples if win_start - 1.0 <= s.ts <= win_end + 1.0]
            if len(clipped) >= 2:
                samples = clipped
        if samples:
            wall_s = (win_end - win_start) if (win_start is not None and win_end is not None and win_end > win_start) else None
            manual_naive = eval_baselines.analyze_manual_naive(samples)
            manual_gap_aware = eval_baselines.analyze_manual_gap_aware(
                samples,
                expected_interval_s=manual_interval_s,
                wall_s=wall_s,
            )
            if trial.get("inject_blackout_s") is not None:
                blackout_observed_in_manual = (manual_gap_aware.get("uncovered_s") or 0.0) >= (
                    0.5 * float(trial["inject_blackout_s"])
                )
            (t_dir / "manual_baselines.json").write_text(
                json.dumps(
                    {
                        "manual_expected_interval_s": manual_interval_s,
                        "window_start_s": win_start,
                        "window_end_s": win_end,
                        "manual_naive": manual_naive,
                        "manual_gap_aware": manual_gap_aware,
                        "blackout_observed_in_manual_csv": blackout_observed_in_manual,
                    },
                    indent=2,
                )
                + "\n",
                encoding="utf-8",
            )

    # 6. Periodic RAPL trace integration (handles multiple wraparounds safely)
    rapl_cpu_pkg_j: float | None = None
    rapl_trace = t_dir / "rapl_trace.jsonl"
    if rapl_trace.is_file():
        rapl_cpu_pkg_j = load_generators.rapl_trace_energy_joules(rapl_trace, start_s=win_start, end_s=win_end)

    return {
        "copied_results": sorted(set(copied_results)),
        "gpu_window_start_s": win_start,
        "gpu_window_end_s": win_end,
        "measured_interval_mean_s": gpu_win["dt_mean_s"],
        "measured_interval_p95_s": gpu_win["dt_p95_s"],
        "latency_p50_ms": (latency_summary or {}).get("latency_p50_ms"),
        "latency_p99_ms": (latency_summary or {}).get("latency_p99_ms"),
        "schedule_lag_p99_ms": (latency_summary or {}).get("schedule_lag_p99_ms"),
        "nvml_energy_j": (nvml_summary or {}).get("energy_j"),
        "truth_energy_j": (nvml_summary or {}).get("energy_j"),
        "manual_expected_interval_s": manual_interval_s if manual_naive is not None else None,
        "manual_naive": manual_naive,
        "manual_gap_aware": manual_gap_aware,
        "blackout_observed_in_manual_csv": blackout_observed_in_manual,
        "rapl_cpu_pkg_j": rapl_cpu_pkg_j,
    }


def run_trial_live(
    trial: dict[str, Any],
    *,
    hpc_bin: str,
    work_dir: Path,
    truth_dir: Path,
    cooldown_s: float,
) -> dict[str, Any]:
    """Executes one live Slurm trial with paired out-of-band truth capture and post-trial scoring."""
    t_dir = truth_dir / trial["trial_id"]
    t_dir.mkdir(parents=True, exist_ok=True)
    results_dir = t_dir / "results"
    results_dir.mkdir(parents=True, exist_ok=True)

    gpu_before = _capture_text(
        [
            "nvidia-smi",
            "--query-gpu=timestamp,persistence_mode,clocks.gr,clocks.mem,temperature.gpu,power.draw,power.limit",
            "--format=csv,noheader,nounits",
        ]
    )
    (t_dir / "gpu_state_before.csv").write_text(gpu_before, encoding="utf-8")

    sdiag_before_path = t_dir / "sdiag_before.txt"
    if trial["run_sdiag"]:
        sdiag_before_path.write_text(_capture_text(["sdiag"]), encoding="utf-8")

    rapl_probe = load_generators.read_rapl_uj() if trial["run_rapl"] else None

    env = os.environ.copy()
    env["TZ"] = "UTC"
    env["BENCHMARK_SCRIPTS_DIR"] = str(BENCHMARK_DIR)
    env["EXPORT_DIR"] = str(results_dir)
    env.update(trial["env"])

    hang_flag: Path | None = None
    if trial["inject_blackout_s"] is not None:
        flag_dir = t_dir / "blackout_flag"
        flag_dir.mkdir(parents=True, exist_ok=True)
        hang_flag = flag_dir / "hang.flag"
        hang_flag.unlink(missing_ok=True)
        fakebin = t_dir / "fakebin"
        _write_blackout_wrapper(fakebin, hang_flag)
        env["PATH"] = f"{fakebin}:{env.get('PATH', '')}"
        env["HPC_COMPOSE_METRICS_TIMEOUT_SECONDS"] = "2"
        env["BLACKOUT_FLAG_DIR"] = str(flag_dir)
        env["HANG_FLAG_PATH"] = "/blackout-flag/hang.flag"

    bg_procs: list[subprocess.Popen[Any]] = []
    squeue_polls = 0
    try:
        if trial["run_nvml_ref"]:
            bg_procs.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        str(SCRIPTS_DIR / "eval_baselines.py"),
                        "nvml-ref",
                        "--out",
                        str(t_dir / "nvml_ref.jsonl"),
                        "--interval",
                        "1.0",
                    ],
                    env=os.environ.copy(),
                    start_new_session=True,
                )
            )
        if trial["run_rapl"] and rapl_probe and rapl_probe.get("available"):
            bg_procs.append(
                subprocess.Popen(
                    [
                        sys.executable,
                        str(BENCHMARK_DIR / "load_generators.py"),
                        "rapl-watch",
                        "--interval-s",
                        "5.0",
                        "--out",
                        str(t_dir / "rapl_trace.jsonl"),
                    ],
                    env=os.environ.copy(),
                    start_new_session=True,
                )
            )
        if trial["run_manual_loop"]:
            manual_csv = t_dir / "manual.csv"
            quoted_csv = shlex.quote(str(manual_csv))
            if trial["inject_blackout_s"] is not None:
                manual_cmd = (
                    "while :; do "
                    "timeout 2 nvidia-smi --query-gpu=timestamp,index,uuid,utilization.gpu,power.draw "
                    f"--format=csv,noheader,nounits >> {quoted_csv} 2>/dev/null || true; "
                    "sleep 1; done"
                )
            else:
                manual_cmd = (
                    "exec nvidia-smi --query-gpu=timestamp,index,uuid,utilization.gpu,power.draw "
                    f"--format=csv,noheader,nounits --loop=1 >> {quoted_csv} 2>/dev/null"
                )
            bg_procs.append(
                subprocess.Popen(["bash", "-c", manual_cmd], env=env, start_new_session=True)
            )

        cmd = [hpc_bin, "up", "--detach"]
        for sf in trial["spec_files"]:
            cmd.extend(["-f", sf])
        up_proc = subprocess.run(cmd, cwd=work_dir, env=env, capture_output=True, text=True, check=False)
        (t_dir / "up_stdout.txt").write_text(up_proc.stdout + "\n" + up_proc.stderr, encoding="utf-8")
        if up_proc.returncode != 0:
            return {**trial, "status": "submit_failed", "job_id": None, "returncode": up_proc.returncode}
        match = _SUBMITTED_JOB_RE.search(up_proc.stdout + "\n" + up_proc.stderr)
        if not match:
            return {**trial, "status": "job_id_parse_failed", "job_id": None}
        job_id = match.group(1)
        final_state, squeue_polls = _wait_for_slurm_job(job_id)
    finally:
        if hang_flag is not None:
            hang_flag.unlink(missing_ok=True)
        for proc in bg_procs:
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
        for proc in bg_procs:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait(timeout=2)

    sdiag_delta: dict[str, Any] | None = None
    if trial["run_sdiag"]:
        sdiag_after_text = _capture_text(["sdiag"])
        (t_dir / "sdiag_after.txt").write_text(sdiag_after_text, encoding="utf-8")
        sdiag_delta = load_generators.diff_sdiag(
            sdiag_before_path.read_text(encoding="utf-8"),
            sdiag_after_text,
            runner_squeue_polls=squeue_polls,
        )
        (t_dir / "sdiag_delta.json").write_text(json.dumps(sdiag_delta, indent=2) + "\n", encoding="utf-8")

    primary_spec = Path(trial["spec_files"][0]).resolve()
    job_metadata_dir = _resolve_job_metadata_dir(primary_spec, work_dir, str(job_id))
    post = collect_and_score_trial_outputs(
        trial,
        t_dir=t_dir,
        job_metadata_dir=job_metadata_dir,
        manual_interval_s=1.0,
    )

    if cooldown_s > 0:
        time.sleep(cooldown_s)

    return {
        **trial,
        **post,
        "status": final_state,
        "job_id": job_id,
        "truth_subdir": str(t_dir.relative_to(truth_dir)),
        "runner_squeue_polls": squeue_polls,
        "sdiag_delta": sdiag_delta,
        "rapl_available": bool(rapl_probe.get("available")) if rapl_probe is not None else None,
    }


_DEFAULT_ALL_SCENARIOS = ("perturbation", "fidelity", "blackout", "phase-eval", "portability")
_VALID_SCENARIOS = (*_DEFAULT_ALL_SCENARIOS, "breakeven", "all")


def _resolve_scenarios(scenario_arg: str | None, scenarios_arg: Sequence[str] | None) -> tuple[str, ...]:
    """Resolves `--scenario` and/or `--scenarios` into a deduplicated ordered scenario tuple."""
    raw_tokens: list[str] = []
    if scenarios_arg:
        for item in scenarios_arg:
            for part in item.split(","):
                tok = part.strip()
                if tok:
                    raw_tokens.append(tok)
    if scenario_arg is not None:
        raw_tokens.append(scenario_arg)
    if not raw_tokens:
        return _DEFAULT_ALL_SCENARIOS

    resolved: list[str] = []
    for tok in raw_tokens:
        if tok not in _VALID_SCENARIOS:
            raise ValueError(f"unknown scenario {tok!r}; expected one of {', '.join(_VALID_SCENARIOS)}")
        expanded = _DEFAULT_ALL_SCENARIOS if tok == "all" else (tok,)
        for name in expanded:
            if name not in resolved:
                resolved.append(name)
    return tuple(resolved)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Seeded randomized-block benchmark campaign runner")
    parser.add_argument(
        "--scenario",
        choices=_VALID_SCENARIOS,
        default=None,
        help="Single scenario to run (default: all base scenarios unless --scenarios is given)",
    )
    parser.add_argument(
        "--scenarios",
        nargs="+",
        default=None,
        help="One or more scenario names (space- or comma-separated, e.g. --scenarios breakeven portability)",
    )
    parser.add_argument("--pilot", action="store_true", help="Run 1 rep per arm/cell")
    parser.add_argument("--dry-run", action="store_true", help="Write randomized manifest without Slurm submission")
    parser.add_argument("--seed", type=int, default=2027)
    parser.add_argument("--fast-interval", choices=("1s", "2s"), default="1s")
    parser.add_argument("--hpc-compose-bin", default=os.environ.get("HPC_COMPOSE_BIN", "hpc-compose"))
    parser.add_argument("--work-dir", type=Path, default=Path.cwd())
    parser.add_argument("--out-dir", type=Path, required=True)
    parser.add_argument("--cooldown-s", type=float, default=10.0)
    parser.add_argument("--sign", action="store_true", help="Pass --sign (v0.5.0 SSHSIG) to unified jobs export")
    parser.add_argument("--sign-key", type=Path, default=None, help="SSH private key for --sign")
    parser.add_argument("--verify-key", type=Path, default=None, help="SSH public key for fail-closed --verify")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        scenarios = _resolve_scenarios(args.scenario, args.scenarios)
    except ValueError as exc:
        parser.error(str(exc))
    schedule = build_trial_schedule(
        scenarios=scenarios,
        seed=args.seed,
        pilot=args.pilot,
        fast_interval=args.fast_interval,
    )
    args.out_dir.mkdir(parents=True, exist_ok=True)
    truth_dir = args.out_dir / "truth"
    truth_dir.mkdir(parents=True, exist_ok=True)

    manifest: dict[str, Any] = {
        "schema_version": 2,
        "mode": "dry_run" if args.dry_run else "live",
        "pilot": args.pilot,
        "seed": args.seed,
        "fast_interval": args.fast_interval,
        "scenarios": list(scenarios),
        "trial_count": len(schedule),
        "trials": [],
        "export_dir": None,
        "export_verified": None,
        "signature_verified": None,
        "ro_crate_valid": None,
    }

    if args.dry_run:
        manifest["trials"] = [{**t, "status": "planned", "job_id": None} for t in schedule]
    else:
        completed_ids: list[str] = []
        for trial in schedule:
            res = run_trial_live(
                trial,
                hpc_bin=args.hpc_compose_bin,
                work_dir=args.work_dir,
                truth_dir=truth_dir,
                cooldown_s=args.cooldown_s,
            )
            manifest["trials"].append(res)
            if res.get("job_id"):
                completed_ids.append(str(res["job_id"]))
            (args.out_dir / "campaign_manifest.json").write_text(
                json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
            )

        if completed_ids:
            export_dir = args.out_dir / "archive"
            # Pass `-f` pointing into SPECS_DIR so lookup targets SPECS_DIR/.hpc-compose/ first
            # and never collides with unrelated repo `.hpc-compose/` job IDs.
            exp_cmd = [
                args.hpc_compose_bin,
                "jobs",
                "export",
                "-f",
                str(SPECS_DIR / "vllm-phase-eval.yaml"),
                "--jobs",
                ",".join(completed_ids),
                "--out",
                str(export_dir),
                "--ro-crate",
                "--tarball",
                "--report",
            ]
            if args.sign:
                exp_cmd.append("--sign")
                if args.sign_key is not None:
                    exp_cmd.extend(["--sign-key", str(args.sign_key)])
            exp_proc = subprocess.run(exp_cmd, cwd=args.work_dir, capture_output=True, text=True, check=False)
            manifest["export_dir"] = str(export_dir)
            if exp_proc.returncode == 0:
                verify_cmd = [args.hpc_compose_bin, "jobs", "export", "--verify", str(export_dir)]
                verify_key = args.verify_key
                if args.sign and verify_key is None and args.sign_key is not None:
                    pub = Path(str(args.sign_key) + ".pub")
                    if pub.is_file():
                        verify_key = pub
                if verify_key is not None:
                    verify_cmd.extend(["--verify-key", str(verify_key)])
                ver_proc = subprocess.run(verify_cmd, cwd=args.work_dir, capture_output=True, text=True, check=False)
                manifest["export_verified"] = ver_proc.returncode == 0
                manifest["signature_verified"] = (
                    (ver_proc.returncode == 0 and verify_key is not None) if args.sign else None
                )
                rc = verify_integrity.validate_ro_crate_bundle(export_dir)
                manifest["ro_crate_valid"] = rc["valid"]
            else:
                manifest["export_verified"] = False
                manifest["export_error"] = (exp_proc.stderr or exp_proc.stdout).strip() or f"exit {exp_proc.returncode}"

        seal_truth_checksums(truth_dir)

    manifest_path = args.out_dir / "campaign_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    if not args.dry_run:
        seal_campaign_checksums(args.out_dir)
    print(f"Wrote {manifest_path} ({len(manifest['trials'])} trials, mode={manifest['mode']})")
    if manifest.get("export_error"):
        print(f"ERROR: jobs export failed: {manifest['export_error']}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
