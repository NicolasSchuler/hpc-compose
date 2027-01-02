#!/usr/bin/env python3
"""Workload drivers and host-side diagnostic helpers for the hpc-compose benchmark harness.

Pure Python 3.11+ stdlib only (plus optional `torch` inside GPU containers when running
real CUDA GEMM compute; pass `--simulate-only` for deterministic unit tests).

Subcommands:
  open-loop   Seeded Poisson arrival-rate HTTP client targeting `/v1/completions`.
  gpu-load    Deterministic GPU load driver (`steady`, `bursty`, `transition` + hang flag).
  sdiag-diff  Diffs two Slurm `sdiag` snapshots into per-RPC count/time deltas.
  rapl-read   Reads Intel RAPL package energy counters safely (handles Linux 5.10+ permissions).
  rapl-watch  Periodically samples Intel RAPL to avoid multi-wraparound misses on long runs.
"""

from __future__ import annotations

import argparse
import itertools
import json
import math
import os
import random
import re
import signal
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

_DEFAULT_PROMPTS: tuple[str, ...] = (
    "Explain why fixed-interval telemetry under-samples bursty workloads in three sentences.",
    "Summarize the difference between CUDA graphs and eager execution for LLM decoding.",
    "List four common sources of GPU idle time during batch inference on Slurm clusters.",
    "Describe how trapezoidal power integration behaves when samples drop during an outage.",
)


def percentile(values: Sequence[float], pct: float) -> float | None:
    """Linear-interpolated percentile (0..100) matching standard statistical convention."""
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return ordered[0]
    rank = max(0.0, min(100.0, float(pct))) / 100.0 * (len(ordered) - 1)
    lo = math.floor(rank)
    hi = math.ceil(rank)
    if lo == hi:
        return ordered[lo]
    return ordered[lo] + (rank - lo) * (ordered[hi] - ordered[lo])


def generate_poisson_schedule(
    rate_rps: float,
    total_duration_s: float,
    *,
    seed: int = 2027,
) -> list[float]:
    """Generates deterministic Poisson arrival offsets (seconds since t=0)."""
    if rate_rps <= 0.0:
        raise ValueError("rate_rps must be positive")
    if total_duration_s <= 0.0:
        return []
    rng = random.Random(seed)
    offsets: list[float] = []
    t = 0.0
    while True:
        t += rng.expovariate(rate_rps)
        if t >= total_duration_s:
            break
        offsets.append(round(t, 6))
    return offsets


def _append_app_metric(
    app_metrics_path: Path,
    *,
    ts_unix: float,
    service: str,
    name: str,
    value: float,
    unit: str,
    direction: str = "lower_is_better",
) -> None:
    row = {
        "ts_unix": round(ts_unix, 3),
        "service": service,
        "name": name,
        "value": round(value, 4),
        "unit": unit,
        "direction": direction,
    }
    app_metrics_path.parent.mkdir(parents=True, exist_ok=True)
    with app_metrics_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(row) + "\n")


def run_open_loop_benchmark(
    *,
    base_url: str,
    model: str,
    rate_rps: float,
    warmup_s: float,
    measure_s: float,
    max_tokens: int,
    seed: int,
    out_dir: Path,
    max_workers: int = 32,
    timeout_s: float = 120.0,
    app_metrics_file: Path | None = None,
    service_name: str = "client",
) -> dict[str, Any]:
    """Runs a seeded open-loop Poisson non-streaming HTTP benchmark against `/v1/completions`."""
    out_dir.mkdir(parents=True, exist_ok=True)
    req_log = out_dir / "requests.jsonl"
    summary_path = out_dir / "latency_summary.json"

    total_s = max(0.0, warmup_s) + max(0.0, measure_s)
    offsets = generate_poisson_schedule(rate_rps, total_s, seed=seed)
    endpoint = base_url.rstrip("/") + "/completions"

    def _send_one(idx: int, scheduled_offset: float, target_mono: float) -> dict[str, Any]:
        prompt = _DEFAULT_PROMPTS[idx % len(_DEFAULT_PROMPTS)]
        payload = json.dumps(
            {
                "model": model,
                "prompt": prompt,
                "max_tokens": max_tokens,
                "temperature": 0.0,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            endpoint,
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        t_dispatch_wall = time.time()
        t_start = time.monotonic()
        lag_ms = max(0.0, (t_start - target_mono) * 1000.0)
        status = 0
        completion_tokens = 0
        error: str | None = None
        try:
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                status = int(getattr(resp, "status", 200))
                body = resp.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(body)
                usage = parsed.get("usage") or {}
                completion_tokens = int(usage.get("completion_tokens") or 0)
            except (json.JSONDecodeError, ValueError, TypeError):
                completion_tokens = 0
        except urllib.error.HTTPError as exc:
            status = int(exc.code)
            error = f"http_{exc.code}"
        except Exception as exc:  # noqa: BLE001  # record any transport/HTTP failure per request without aborting worker
            error = f"{type(exc).__name__}: {exc}"
        latency_ms = (time.monotonic() - t_start) * 1000.0
        return {
            "request_index": idx,
            "scheduled_offset_s": scheduled_offset,
            "schedule_lag_ms": round(lag_ms, 3),
            "in_warmup": scheduled_offset < warmup_s,
            "dispatch_unix": round(t_dispatch_wall, 3),
            "status": status,
            "ok": (200 <= status < 300) and error is None,
            "latency_ms": round(latency_ms, 3),
            "completion_tokens": completion_tokens,
            "error": error,
        }

    t0_mono = time.monotonic()
    t0_wall = time.time()
    futures = []
    with ThreadPoolExecutor(max_workers=max(1, max_workers)) as pool:
        for idx, offset in enumerate(offsets):
            target = t0_mono + offset
            rem = target - time.monotonic()
            if rem > 0:
                time.sleep(rem)
            futures.append(pool.submit(_send_one, idx, offset, target))
        records: list[dict[str, Any]] = [fut.result() for fut in futures]

    t1_wall = time.time()
    with req_log.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")

    measured = [r for r in records if not r["in_warmup"]]
    ok_measured = [r for r in measured if r["ok"]]
    latencies = [float(r["latency_ms"]) for r in ok_measured]
    lags = [float(r["schedule_lag_ms"]) for r in measured]
    total_tokens = sum(int(r["completion_tokens"]) for r in ok_measured)
    eff_measure_s = max(measure_s, 1e-6)

    p50 = percentile(latencies, 50.0)
    p95 = percentile(latencies, 95.0)
    p99 = percentile(latencies, 99.0)
    lag_p50 = percentile(lags, 50.0)
    lag_p95 = percentile(lags, 95.0)
    lag_p99 = percentile(lags, 99.0)
    lag_max = max(lags) if lags else None
    tok_per_s = total_tokens / eff_measure_s if total_tokens > 0 else 0.0
    req_per_s = len(ok_measured) / eff_measure_s

    summary: dict[str, Any] = {
        "seed": seed,
        "rate_rps": rate_rps,
        "warmup_s": warmup_s,
        "measure_s": measure_s,
        "started_unix": round(t0_wall, 3),
        "finished_unix": round(t1_wall, 3),
        "total_requests": len(records),
        "measured_requests": len(measured),
        "ok_measured_requests": len(ok_measured),
        "error_measured_requests": len(measured) - len(ok_measured),
        "latency_p50_ms": round(p50, 3) if p50 is not None else None,
        "latency_p95_ms": round(p95, 3) if p95 is not None else None,
        "latency_p99_ms": round(p99, 3) if p99 is not None else None,
        "schedule_lag_p50_ms": round(lag_p50, 3) if lag_p50 is not None else None,
        "schedule_lag_p95_ms": round(lag_p95, 3) if lag_p95 is not None else None,
        "schedule_lag_p99_ms": round(lag_p99, 3) if lag_p99 is not None else None,
        "schedule_lag_max_ms": round(lag_max, 3) if lag_max is not None else None,
        "achieved_rps": round(req_per_s, 4),
        "completion_tokens": total_tokens,
        "completion_tok_per_s": round(tok_per_s, 3),
    }
    summary_path.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    metrics_file = app_metrics_file
    if metrics_file is None:
        env_path = os.environ.get("HPC_COMPOSE_APP_METRICS_FILE")
        if env_path:
            metrics_file = Path(env_path)
    if metrics_file is not None:
        if p99 is not None:
            _append_app_metric(
                metrics_file,
                ts_unix=t1_wall,
                service=service_name,
                name="open_loop_p99_ms",
                value=p99,
                unit="ms",
                direction="lower_is_better",
            )
        if p50 is not None:
            _append_app_metric(
                metrics_file,
                ts_unix=t1_wall,
                service=service_name,
                name="open_loop_p50_ms",
                value=p50,
                unit="ms",
                direction="lower_is_better",
            )
        if tok_per_s > 0.0:
            _append_app_metric(
                metrics_file,
                ts_unix=t1_wall,
                service=service_name,
                name="open_loop_tok_s",
                value=tok_per_s,
                unit="tok/s",
                direction="higher_is_better",
            )
    return summary


def run_gpu_load(
    *,
    mode: str,
    duration_s: float,
    active_s: float = 7.0,
    idle_s: float = 6.0,
    transition_at_s: float | None = None,
    blackout_start_s: float | None = None,
    blackout_duration_s: float = 0.0,
    hang_flag: Path | None = None,
    matrix_size: int = 4096,
    schedule_out: Path,
    simulate_only: bool = False,
) -> dict[str, Any]:
    """Runs deterministic GPU compute patterns (`steady`, `bursty`, `transition`) and optional hang flag."""
    if mode not in ("steady", "bursty", "transition"):
        raise ValueError(f"unsupported mode: {mode}")

    torch_mod: Any = None
    mat_a: Any = None
    mat_b: Any = None
    if not simulate_only:
        try:
            import torch  # type: ignore[import-not-found]

            if not torch.cuda.is_available():
                raise RuntimeError("CUDA GPU unavailable; pass --simulate-only for CPU dry runs")
            torch_mod = torch
            device = torch.device("cuda:0")
            mat_a = torch.randn((matrix_size, matrix_size), device=device, dtype=torch.float16)
            mat_b = torch.randn((matrix_size, matrix_size), device=device, dtype=torch.float16)
            _ = torch.matmul(mat_a, mat_b)
            torch.cuda.synchronize()
        except ImportError as exc:
            raise RuntimeError(
                "PyTorch is required for real GPU compute; pass --simulate-only for dry runs"
            ) from exc

    def _burn_until(deadline_mono: float) -> int:
        iters = 0
        if torch_mod is not None:
            while time.monotonic() < deadline_mono:
                _ = torch_mod.matmul(mat_a, mat_b)
                iters += 1
                if iters % 8 == 0:
                    torch_mod.cuda.synchronize()
            torch_mod.cuda.synchronize()
        else:
            rem = deadline_mono - time.monotonic()
            if rem > 0:
                time.sleep(rem)
        return iters

    def _set_hang(active: bool) -> None:
        if hang_flag is None:
            return
        if active:
            hang_flag.parent.mkdir(parents=True, exist_ok=True)
            hang_flag.write_text(f"{time.time():.3f}\n", encoding="utf-8")
        else:
            hang_flag.unlink(missing_ok=True)

    intervals: list[dict[str, Any]] = []
    blackout_events: list[dict[str, Any]] = []
    t0_mono = time.monotonic()
    t0_wall = time.time()
    end_mono = t0_mono + max(0.0, duration_s)

    try:
        if mode == "steady":
            iv_start = time.time()
            iters = _burn_until(end_mono)
            intervals.append(
                {"state": "active", "start_unix": round(iv_start, 3), "end_unix": round(time.time(), 3), "iters": iters}
            )
        elif mode == "bursty":
            if active_s <= 0.0 and idle_s <= 0.0:
                raise ValueError("bursty mode requires active_s > 0 or idle_s > 0")
            while time.monotonic() < end_mono:
                a_end = min(end_mono, time.monotonic() + max(0.0, active_s))
                if a_end > time.monotonic():
                    a_start_wall = time.time()
                    iters = _burn_until(a_end)
                    intervals.append(
                        {
                            "state": "active",
                            "start_unix": round(a_start_wall, 3),
                            "end_unix": round(time.time(), 3),
                            "iters": iters,
                        }
                    )
                i_end = min(end_mono, time.monotonic() + max(0.0, idle_s))
                if i_end > time.monotonic():
                    i_start_wall = time.time()
                    time.sleep(max(0.0, i_end - time.monotonic()))
                    intervals.append(
                        {"state": "idle", "start_unix": round(i_start_wall, 3), "end_unix": round(time.time(), 3)}
                    )
        else:
            trans_s = transition_at_s if transition_at_s is not None else (duration_s / 2.0)
            trans_mono = min(end_mono, t0_mono + max(0.0, trans_s))
            b_start_mono = (
                t0_mono + max(0.0, blackout_start_s)
                if blackout_start_s is not None and blackout_duration_s > 0.0
                else None
            )
            b_end_mono = (
                min(end_mono, b_start_mono + blackout_duration_s) if b_start_mono is not None else None
            )

            boundaries = sorted(
                {
                    t0_mono,
                    trans_mono,
                    end_mono,
                    *(x for x in (b_start_mono, b_end_mono) if x is not None and t0_mono <= x <= end_mono),
                }
            )
            hang_active = False
            blackout_open_wall: float | None = None
            for seg_lo, seg_hi in itertools.pairwise(boundaries):
                if seg_hi <= seg_lo:
                    continue
                mid = 0.5 * (seg_lo + seg_hi)
                want_hang = (
                    b_start_mono is not None
                    and b_end_mono is not None
                    and b_start_mono <= mid < b_end_mono
                )
                if want_hang and not hang_active:
                    _set_hang(True)
                    hang_active = True
                    blackout_open_wall = time.time()
                elif not want_hang and hang_active:
                    _set_hang(False)
                    hang_active = False
                    if blackout_open_wall is not None:
                        blackout_events.append(
                            {
                                "start_unix": round(blackout_open_wall, 3),
                                "end_unix": round(time.time(), 3),
                                "duration_s": round(time.time() - blackout_open_wall, 3),
                            }
                        )
                        blackout_open_wall = None

                is_active = mid < trans_mono
                seg_start_wall = time.time()
                if is_active:
                    iters = _burn_until(seg_hi)
                    intervals.append(
                        {
                            "state": "active",
                            "start_unix": round(seg_start_wall, 3),
                            "end_unix": round(time.time(), 3),
                            "iters": iters,
                            "blackout": hang_active,
                        }
                    )
                else:
                    rem = seg_hi - time.monotonic()
                    if rem > 0:
                        time.sleep(rem)
                    intervals.append(
                        {
                            "state": "idle",
                            "start_unix": round(seg_start_wall, 3),
                            "end_unix": round(time.time(), 3),
                            "blackout": hang_active,
                        }
                    )
            if hang_active:
                _set_hang(False)
                if blackout_open_wall is not None:
                    blackout_events.append(
                        {
                            "start_unix": round(blackout_open_wall, 3),
                            "end_unix": round(time.time(), 3),
                            "duration_s": round(time.time() - blackout_open_wall, 3),
                        }
                    )
    finally:
        _set_hang(False)

    t1_wall = time.time()
    schedule: dict[str, Any] = {
        "mode": mode,
        "simulate_only": simulate_only,
        "started_unix": round(t0_wall, 3),
        "finished_unix": round(t1_wall, 3),
        "duration_s": round(t1_wall - t0_wall, 3),
        "intervals": intervals,
        "blackouts": blackout_events,
    }
    schedule_out.parent.mkdir(parents=True, exist_ok=True)
    schedule_out.write_text(json.dumps(schedule, indent=2) + "\n", encoding="utf-8")
    return schedule


# Real Slurm `sdiag` prints `\t%-40s(%5u) count:%-6u ave_time:%-6u total_time:%lu`
# so whitespace separates the RPC name and `(`.
_SDIAG_RPC_RE = re.compile(
    r"^\s*([A-Z0-9_]+)\s*\(\s*(\d+)\s*\)\s+count:(\d+)\s+ave_time:(\d+)\s+total_time:(\d+)"
)
_SDIAG_DATA_SINCE_RE = re.compile(r"^\s*Data since\s+(.+?)\s*$")


def parse_sdiag_data_since(text: str) -> str | None:
    """Extracts the `Data since ...` header line from `sdiag` output."""
    for line in text.splitlines():
        m = _SDIAG_DATA_SINCE_RE.match(line)
        if m:
            return m.group(1).strip()
    return None


def parse_sdiag(text: str) -> dict[str, dict[str, int]]:
    """Parses `sdiag` RPC lines into `{rpc_name: {code, count, ave_time_us, total_time_us}}`."""
    rpcs: dict[str, dict[str, int]] = {}
    for line in text.splitlines():
        m = _SDIAG_RPC_RE.match(line)
        if not m:
            continue
        name, code, count, ave_us, total_us = m.groups()
        rpcs[name] = {
            "code": int(code),
            "count": int(count),
            "ave_time_us": int(ave_us),
            "total_time_us": int(total_us),
        }
    return rpcs


def diff_sdiag(
    before_text: str,
    after_text: str,
    *,
    runner_squeue_polls: int = 0,
) -> dict[str, Any]:
    """Computes per-RPC count and controller-time deltas, flagging UTC midnight/restart resets."""
    since_before = parse_sdiag_data_since(before_text)
    since_after = parse_sdiag_data_since(after_text)
    before = parse_sdiag(before_text)
    after = parse_sdiag(after_text)
    deltas: dict[str, dict[str, int]] = {}
    total_count_delta = 0
    total_time_us_delta = 0
    negative_delta_rpcs: list[str] = []
    for name in sorted(set(before) | set(after)):
        b = before.get(name, {"count": 0, "total_time_us": 0})
        a = after.get(name, {"count": 0, "total_time_us": 0})
        dc = a["count"] - b["count"]
        dt_us = a["total_time_us"] - b["total_time_us"]
        if dc < 0 or dt_us < 0:
            negative_delta_rpcs.append(name)
        if dc != 0 or dt_us != 0:
            deltas[name] = {"count_delta": dc, "total_time_us_delta": dt_us}
        total_count_delta += dc
        total_time_us_delta += dt_us

    counter_reset = (
        bool(negative_delta_rpcs)
        or (since_before is not None and since_after is not None and since_before != since_after)
    )
    step_create = deltas.get("REQUEST_JOB_STEP_CREATE", {}).get("count_delta", 0)
    step_info = deltas.get("REQUEST_JOB_STEP_INFO", {}).get("count_delta", 0)
    job_info = deltas.get("REQUEST_JOB_INFO", {}).get("count_delta", 0)
    net_total = max(0, total_count_delta - max(0, int(runner_squeue_polls))) if not counter_reset else None
    return {
        "data_since_before": since_before,
        "data_since_after": since_after,
        "counter_reset_detected": counter_reset,
        "negative_delta_rpcs": negative_delta_rpcs,
        "runner_squeue_polls": max(0, int(runner_squeue_polls)),
        "total_rpc_count_delta": total_count_delta,
        "net_rpc_count_delta": net_total,
        "total_rpc_time_us_delta": total_time_us_delta,
        "step_create_delta": step_create,
        "step_info_delta": step_info,
        "job_info_delta": job_info,
        "sampler_step_rpcs_delta": step_create + step_info,
        "rpcs": deltas,
    }


def read_rapl_uj(zone_dir: Path = Path("/sys/class/powercap/intel-rapl:0")) -> dict[str, Any]:
    """Reads Intel RAPL package energy counter safely (handles Linux 5.10+ root-only permissions)."""
    energy_path = zone_dir / "energy_uj"
    max_path = zone_dir / "max_energy_range_uj"
    if not energy_path.is_file():
        return {
            "available": False,
            "zone": str(zone_dir),
            "energy_uj": None,
            "max_energy_range_uj": None,
            "error": "energy_uj not found",
        }
    try:
        energy_uj = int(energy_path.read_text(encoding="utf-8").strip())
        max_uj = int(max_path.read_text(encoding="utf-8").strip()) if max_path.is_file() else None
    except (OSError, ValueError) as exc:
        return {
            "available": False,
            "zone": str(zone_dir),
            "energy_uj": None,
            "max_energy_range_uj": None,
            "error": f"{type(exc).__name__}: {exc}",
        }
    return {
        "available": True,
        "zone": str(zone_dir),
        "ts_unix": round(time.time(), 3),
        "energy_uj": energy_uj,
        "max_energy_range_uj": max_uj,
        "error": None,
    }


def rapl_delta_joules(before_uj: int, after_uj: int, max_range_uj: int | None = None) -> float:
    """Computes RAPL energy delta in Joules across a single counter wraparound."""
    if after_uj >= before_uj:
        diff_uj = after_uj - before_uj
    elif max_range_uj is not None and max_range_uj > before_uj:
        diff_uj = (max_range_uj - before_uj) + after_uj
    else:
        raise ValueError("RAPL counter wrapped without valid max_energy_range_uj")
    return round(diff_uj / 1_000_000.0, 4)


def run_rapl_watcher(
    out_path: Path,
    *,
    zone_dir: Path = Path("/sys/class/powercap/intel-rapl:0"),
    interval_s: float = 5.0,
    duration_s: float | None = None,
) -> int:
    """Periodically polls RAPL counters into JSONL so multi-wraparound long runs stay exact."""
    first = read_rapl_uj(zone_dir)
    if not first.get("available"):
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(first) + "\n", encoding="utf-8")
        return 0

    stop = False

    def _handle(_sig: int, _frame: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _handle)
    signal.signal(signal.SIGINT, _handle)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    deadline = (time.monotonic() + duration_s) if duration_s is not None else None
    with out_path.open("w", encoding="utf-8") as fh:
        fh.write(json.dumps(first) + "\n")
        fh.flush()
        step_s = max(0.2, interval_s)
        while not stop:
            if deadline is not None and time.monotonic() >= deadline:
                break
            wake_at = time.monotonic() + step_s
            while not stop and time.monotonic() < wake_at:
                if deadline is not None and time.monotonic() >= deadline:
                    break
                time.sleep(min(0.2, max(0.01, wake_at - time.monotonic())))
            sample = read_rapl_uj(zone_dir)
            if not sample.get("available"):
                break
            fh.write(json.dumps(sample) + "\n")
            fh.flush()
            if stop:
                break
    return 0


def rapl_trace_energy_joules(
    trace_path: Path,
    *,
    start_s: float | None = None,
    end_s: float | None = None,
) -> float | None:
    """Integrates a periodic RAPL JSONL trace, handling multiple counter wraparounds cleanly."""
    if not trace_path.is_file():
        return None
    samples: list[dict[str, Any]] = []
    for line in trace_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not row.get("available") or row.get("energy_uj") is None or row.get("ts_unix") is None:
            continue
        ts = float(row["ts_unix"])
        if start_s is not None and ts < start_s:
            continue
        if end_s is not None and ts > end_s:
            continue
        samples.append(row)
    if len(samples) < 2:
        return None
    samples.sort(key=lambda r: float(r["ts_unix"]))
    total_j = 0.0
    for left, right in itertools.pairwise(samples):
        try:
            total_j += rapl_delta_joules(
                int(left["energy_uj"]),
                int(right["energy_uj"]),
                left.get("max_energy_range_uj") or right.get("max_energy_range_uj"),
            )
        except ValueError:
            return None
    return round(total_j, 4)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Benchmark workload generators and diagnostics helpers")
    sub = parser.add_subparsers(dest="cmd", required=True)

    ol = sub.add_parser("open-loop", help="Seeded Poisson open-loop HTTP benchmark client")
    ol.add_argument("--base-url", default="http://127.0.0.1:8000/v1")
    ol.add_argument("--model", required=True)
    ol.add_argument("--rate-rps", type=float, default=1.5)
    ol.add_argument("--warmup-s", type=float, default=20.0)
    ol.add_argument("--measure-s", type=float, default=90.0)
    ol.add_argument("--max-tokens", type=int, default=64)
    ol.add_argument("--seed", type=int, default=2027)
    ol.add_argument("--max-workers", type=int, default=32)
    ol.add_argument("--out-dir", type=Path, required=True)
    ol.add_argument("--app-metrics-file", type=Path, default=None)

    gl = sub.add_parser("gpu-load", help="Deterministic GPU compute driver (steady / bursty / transition)")
    gl.add_argument("--mode", choices=("steady", "bursty", "transition"), required=True)
    gl.add_argument("--duration-s", type=float, default=120.0)
    gl.add_argument("--active-s", type=float, default=7.0)
    gl.add_argument("--idle-s", type=float, default=6.0)
    gl.add_argument("--transition-at-s", type=float, default=None)
    gl.add_argument("--blackout-start-s", type=float, default=None)
    gl.add_argument("--blackout-duration-s", type=float, default=0.0)
    gl.add_argument("--hang-flag", type=Path, default=None)
    gl.add_argument("--matrix-size", type=int, default=4096)
    gl.add_argument("--schedule-out", type=Path, required=True)
    gl.add_argument("--simulate-only", action="store_true")

    sd = sub.add_parser("sdiag-diff", help="Diff two sdiag output captures")
    sd.add_argument("--before", type=Path, required=True)
    sd.add_argument("--after", type=Path, required=True)
    sd.add_argument("--runner-squeue-polls", type=int, default=0)
    sd.add_argument("--out", type=Path, default=None)

    rp = sub.add_parser("rapl-read", help="Read Intel RAPL package energy counter safely")
    rp.add_argument("--zone", type=Path, default=Path("/sys/class/powercap/intel-rapl:0"))

    rw = sub.add_parser("rapl-watch", help="Periodically sample Intel RAPL into JSONL")
    rw.add_argument("--zone", type=Path, default=Path("/sys/class/powercap/intel-rapl:0"))
    rw.add_argument("--interval-s", type=float, default=5.0)
    rw.add_argument("--duration-s", type=float, default=None)
    rw.add_argument("--out", type=Path, required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.cmd == "open-loop":
        summary = run_open_loop_benchmark(
            base_url=args.base_url,
            model=args.model,
            rate_rps=args.rate_rps,
            warmup_s=args.warmup_s,
            measure_s=args.measure_s,
            max_tokens=args.max_tokens,
            seed=args.seed,
            out_dir=args.out_dir,
            max_workers=args.max_workers,
            app_metrics_file=args.app_metrics_file,
        )
        print(json.dumps(summary, indent=2))
        return 0 if summary["ok_measured_requests"] > 0 or summary["measured_requests"] == 0 else 1
    if args.cmd == "gpu-load":
        schedule = run_gpu_load(
            mode=args.mode,
            duration_s=args.duration_s,
            active_s=args.active_s,
            idle_s=args.idle_s,
            transition_at_s=args.transition_at_s,
            blackout_start_s=args.blackout_start_s,
            blackout_duration_s=args.blackout_duration_s,
            hang_flag=args.hang_flag,
            matrix_size=args.matrix_size,
            schedule_out=args.schedule_out,
            simulate_only=args.simulate_only,
        )
        print(json.dumps(schedule, indent=2))
        return 0
    if args.cmd == "sdiag-diff":
        delta = diff_sdiag(
            args.before.read_text(encoding="utf-8", errors="replace"),
            args.after.read_text(encoding="utf-8", errors="replace"),
            runner_squeue_polls=args.runner_squeue_polls,
        )
        rendered = json.dumps(delta, indent=2) + "\n"
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(rendered, encoding="utf-8")
        else:
            sys.stdout.write(rendered)
        return 0
    if args.cmd == "rapl-read":
        print(json.dumps(read_rapl_uj(args.zone), indent=2))
        return 0
    if args.cmd == "rapl-watch":
        return run_rapl_watcher(
            args.out,
            zone_dir=args.zone,
            interval_s=args.interval_s,
            duration_s=args.duration_s,
        )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
