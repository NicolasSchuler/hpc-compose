#!/usr/bin/env python3
"""Reusable evaluation baselines and paired NVML reference logger for hpc-compose.

Provides:
1. Analytic known-answer ground-truth integration for scripted `simgpu` load schedules
   (250 W active / 25 W idle).
2. Two honest manual baselines over raw `nvidia-smi` CSV or `gpu.jsonl` streams:
   - `analyze_manual_naive`: textbook trapezoid + left-hold idle without coverage awareness.
   - `analyze_manual_gap_aware`: careful gap-aware analyzer that skips inter-sample gaps
     exceeding `gap_factor * expected_interval_s` and supports the same 95% coverage
     exclusion rule (`careful_manual_excluded`), while honestly disclosing the absence
     of sealed coverage proof and single-node visibility.
3. `nvml-ref`: 1 Hz cumulative NVML energy reference logger (`nvmlDeviceGetTotalEnergyConsumption`)
   with a `--simgpu-claims-dir` fallback for deterministic `dev-cluster` drills.
4. `compare`: joins analytic truth / NVML reference, manual baselines, and `hpc-compose stats --summary`
   JSON into a structured comparison payload.
"""

from __future__ import annotations

import argparse
import csv
import ctypes
import dataclasses
import datetime as dt
import itertools
import json
import math
import os
import signal
import sys
import time
from collections import defaultdict
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

DEFAULT_IDLE_THRESHOLD_PCT = 5.0
DEFAULT_ACTIVE_POWER_W = 250.0
DEFAULT_IDLE_POWER_W = 25.0
DEFAULT_ACTIVE_UTIL_PCT = 90.0


@dataclasses.dataclass(frozen=True)
class GpuSample:
    ts: float
    node: str
    device_id: str
    util_gpu_pct: float | None
    power_w: float | None


def parse_timestamp_seconds(raw: str, *, naive_tz: dt.tzinfo | None = None) -> float | None:
    text = raw.strip()
    if not text:
        return None
    try:
        return float(text)
    except ValueError:
        pass
    if text.endswith("Z"):
        text_iso = text[:-1] + "+00:00"
    else:
        text_iso = text
    fallback_tz = naive_tz if naive_tz is not None else dt.UTC
    try:
        parsed = dt.datetime.fromisoformat(text_iso)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=fallback_tz)
        return parsed.timestamp()
    except ValueError:
        pass
    for fmt in ("%Y/%m/%d %H:%M:%S.%f", "%Y/%m/%d %H:%M:%S"):
        try:
            parsed = dt.datetime.strptime(text, fmt)
            if naive_tz is not None:
                parsed = parsed.replace(tzinfo=naive_tz)
            return parsed.timestamp()
        except ValueError:
            continue
    return None


def _parse_float(raw: Any) -> float | None:
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        return val if math.isfinite(val) else None
    text = str(raw).strip()
    if not text or text.upper() in ("[N/A]", "N/A", "NA", "NONE", "NULL"):
        return None
    try:
        val = float(text)
        return val if math.isfinite(val) else None
    except ValueError:
        return None


def load_nvidia_smi_csv(
    path: Path,
    default_node: str = "batch",
    *,
    naive_tz: dt.tzinfo | None = None,
) -> list[GpuSample]:
    """Parses `nvidia-smi --query-gpu=timestamp,index,uuid,utilization.gpu,power.draw --format=csv,noheader,nounits`.

    Because `nvidia-smi` formats naive timestamps in host local time (unless launched with
    `TZ=UTC`), pass `naive_tz=dt.timezone.utc` when the CSV was captured under `TZ=UTC`;
    otherwise naive `YYYY/MM/DD HH:MM:SS` timestamps default to the host local timezone.
    """
    samples: list[GpuSample] = []
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        reader = csv.reader(fh)
        for row in reader:
            if not row or len(row) < 5:
                continue
            first = row[0].strip().lower()
            if first == "timestamp":
                continue
            ts = parse_timestamp_seconds(row[0], naive_tz=naive_tz)
            if ts is None:
                continue
            idx = row[1].strip()
            uuid = row[2].strip()
            dev_id = uuid if uuid and uuid != "[N/A]" else (idx or "0")
            util = _parse_float(row[3])
            power = _parse_float(row[4])
            node = row[5].strip() if len(row) >= 6 and row[5].strip() else default_node
            samples.append(GpuSample(ts=ts, node=node, device_id=dev_id, util_gpu_pct=util, power_w=power))
    return samples


def load_gpu_jsonl(path: Path) -> list[GpuSample]:
    """Parses `hpc-compose` `metrics/gpu.jsonl` rows (skipping MIG slice rows for board power)."""
    samples: list[GpuSample] = []
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            text = line.strip()
            if not text:
                continue
            try:
                obj = json.loads(text)
            except json.JSONDecodeError:
                continue
            if obj.get("device_kind") == "mig":
                continue
            ts = parse_timestamp_seconds(str(obj.get("sampled_at", "")))
            if ts is None:
                continue
            node = str(obj.get("node") or "")
            dev_id = str(obj.get("uuid") or obj.get("index") or "0")
            util = _parse_float(obj.get("utilization_gpu"))
            power = _parse_float(obj.get("power_draw_w"))
            samples.append(GpuSample(ts=ts, node=node, device_id=dev_id, util_gpu_pct=util, power_w=power))
    return samples


def analytic_truth(
    start_s: float,
    end_s: float,
    claims: Sequence[tuple[float, float]],
    *,
    gpu_count: int = 1,
    active_power_w: float = DEFAULT_ACTIVE_POWER_W,
    idle_power_w: float = DEFAULT_IDLE_POWER_W,
    active_util_pct: float = DEFAULT_ACTIVE_UTIL_PCT,
    idle_threshold_pct: float = DEFAULT_IDLE_THRESHOLD_PCT,
) -> dict[str, Any]:
    """Computes exact analytic energy, idle GPU-seconds, and utilization for piecewise-constant load."""
    wall_s = max(0.0, float(end_s) - float(start_s))
    clipped: list[tuple[float, float]] = []
    for lo, hi in claims:
        c_lo = max(float(start_s), float(lo))
        c_hi = min(float(end_s), float(hi))
        if c_hi > c_lo:
            clipped.append((c_lo, c_hi))
    clipped.sort()
    merged: list[tuple[float, float]] = []
    for lo, hi in clipped:
        if merged and lo <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    active_s = sum(hi - lo for lo, hi in merged)
    idle_s = max(0.0, wall_s - active_s)
    total_energy_j = gpu_count * (active_s * active_power_w + idle_s * idle_power_w)
    idle_gpu_s = gpu_count * (
        (idle_s if 0.0 <= idle_threshold_pct else 0.0)
        + (active_s if active_util_pct <= idle_threshold_pct else 0.0)
    )
    util_mean_pct = (active_s * active_util_pct / wall_s) if wall_s > 0.0 else None
    return {
        "wall_s": round(wall_s, 4),
        "active_s": round(active_s, 4),
        "idle_s": round(idle_s, 4),
        "gpu_count": gpu_count,
        "energy_j": round(total_energy_j, 2),
        "energy_wh": round(total_energy_j / 3600.0, 4),
        "idle_gpu_s": round(idle_gpu_s, 2),
        "util_mean_pct": round(util_mean_pct, 2) if util_mean_pct is not None else None,
    }


def _group_by_device(samples: Iterable[GpuSample]) -> dict[tuple[str, str], list[GpuSample]]:
    grouped: dict[tuple[str, str], list[GpuSample]] = defaultdict(list)
    for sample in samples:
        grouped[(sample.node, sample.device_id)].append(sample)
    ordered: dict[tuple[str, str], list[GpuSample]] = {}
    for key in sorted(grouped):
        rows = grouped[key]
        rows.sort(key=lambda s: s.ts)
        ordered[key] = rows
    return ordered


def analyze_manual_naive(
    samples: Sequence[GpuSample],
    *,
    idle_threshold_pct: float = DEFAULT_IDLE_THRESHOLD_PCT,
    watchdog_window_s: float | None = None,
) -> dict[str, Any]:
    """Textbook naive manual analyzer: bridges all gaps unconditionally with zero coverage awareness."""
    by_device = _group_by_device(samples)
    total_j = 0.0
    idle_gpu_s = 0.0
    observed_s = 0.0
    observed_nodes = {node for (node, _) in by_device}
    util_weighted = 0.0
    util_weight = 0.0
    max_continuous_idle_s = 0.0

    for rows in by_device.values():
        dev_span = 0.0
        cur_idle_streak = 0.0
        for left, right in itertools.pairwise(rows):
            dt_s = right.ts - left.ts
            if dt_s <= 0.0:
                continue
            dev_span += dt_s
            if left.power_w is not None and right.power_w is not None:
                total_j += 0.5 * (left.power_w + right.power_w) * dt_s
            if left.util_gpu_pct is not None:
                util_weighted += left.util_gpu_pct * dt_s
                util_weight += dt_s
                if left.util_gpu_pct <= idle_threshold_pct:
                    idle_gpu_s += dt_s
                    cur_idle_streak += dt_s
                    max_continuous_idle_s = max(max_continuous_idle_s, cur_idle_streak)
                else:
                    cur_idle_streak = 0.0
        observed_s = max(observed_s, dev_span)

    naive_idle_alert = (
        watchdog_window_s is not None and max_continuous_idle_s >= watchdog_window_s
    )
    return {
        "method": "manual_naive",
        "observed_nodes": len(observed_nodes),
        "device_count": len(by_device),
        "observed_s": round(observed_s, 2),
        "uncovered_s": 0.0,
        "degraded": False,
        "coverage_proof_sealed": False,
        "energy_j": round(total_j, 2),
        "energy_wh": round(total_j / 3600.0, 4),
        "idle_gpu_s": round(idle_gpu_s, 2),
        "util_mean_pct": round(util_weighted / util_weight, 2) if util_weight > 0.0 else None,
        "idle_alert_triggered": naive_idle_alert,
    }


def analyze_manual_gap_aware(
    samples: Sequence[GpuSample],
    *,
    expected_interval_s: float,
    gap_factor: float = 2.5,
    idle_threshold_pct: float = DEFAULT_IDLE_THRESHOLD_PCT,
    wall_s: float | None = None,
    watchdog_window_s: float | None = None,
) -> dict[str, Any]:
    """Independent gap-aware manual analyzer: excludes inter-sample gaps > gap_factor * interval.

    Matches single-node temporal blackout exclusion and resets idle watchdog streaks across
    excluded gaps, while still lacking sealed multi-node `CollectorCoverage` proof and
    allocation-scope watchdog gating across missing nodes.
    """
    gap_threshold = max(0.0, float(expected_interval_s) * float(gap_factor))
    by_device = _group_by_device(samples)
    total_j = 0.0
    idle_gpu_s = 0.0
    gap_count = 0
    observed_nodes = {node for (node, _) in by_device}
    util_weighted = 0.0
    util_weight = 0.0
    device_coverages: list[tuple[float, float]] = []
    min_ts: float | None = None
    max_ts: float | None = None
    max_continuous_idle_s = 0.0

    for rows in by_device.values():
        if rows:
            if min_ts is None or rows[0].ts < min_ts:
                min_ts = rows[0].ts
            if max_ts is None or rows[-1].ts > max_ts:
                max_ts = rows[-1].ts
        dev_obs = 0.0
        dev_unc = 0.0
        cur_idle_streak = 0.0
        for left, right in itertools.pairwise(rows):
            dt_s = right.ts - left.ts
            if dt_s <= 0.0:
                continue
            if gap_threshold > 0.0 and dt_s > gap_threshold:
                dev_unc += dt_s
                gap_count += 1
                cur_idle_streak = 0.0
                continue
            dev_obs += dt_s
            if left.power_w is not None and right.power_w is not None:
                total_j += 0.5 * (left.power_w + right.power_w) * dt_s
            if left.util_gpu_pct is not None:
                util_weighted += left.util_gpu_pct * dt_s
                util_weight += dt_s
                if left.util_gpu_pct <= idle_threshold_pct:
                    idle_gpu_s += dt_s
                    cur_idle_streak += dt_s
                    max_continuous_idle_s = max(max_continuous_idle_s, cur_idle_streak)
                else:
                    cur_idle_streak = 0.0
        device_coverages.append((dev_obs, dev_unc))

    global_span = max(0.0, max_ts - min_ts) if min_ts is not None and max_ts is not None else 0.0
    target_span = max(global_span, max(0.0, float(wall_s)) if wall_s is not None else 0.0)
    if device_coverages:
        total_dev_obs = 0.0
        total_dev_unc = 0.0
        for dev_obs, dev_unc in device_coverages:
            missing_span = target_span - (dev_obs + dev_unc)
            if missing_span <= 1e-6:
                missing_span = 0.0
            total_dev_obs += dev_obs
            total_dev_unc += dev_unc + missing_span
        n_devices = float(len(device_coverages))
        observed_s = total_dev_obs / n_devices
        uncovered_s = total_dev_unc / n_devices
    else:
        observed_s = 0.0
        uncovered_s = target_span

    gap_aware_idle_alert = (
        watchdog_window_s is not None and max_continuous_idle_s >= watchdog_window_s
    )
    cov_denom = observed_s + uncovered_s
    coverage_ratio = (observed_s / cov_denom) if cov_denom > 0.0 else 0.0
    return {
        "method": "manual_gap_aware",
        "gap_threshold_s": round(gap_threshold, 2),
        "observed_nodes": len(observed_nodes),
        "device_count": len(by_device),
        "observed_s": round(observed_s, 2),
        "uncovered_s": round(uncovered_s, 2),
        "coverage_ratio": round(coverage_ratio, 4),
        "gap_count": gap_count,
        "degraded": gap_count > 0 or uncovered_s > 0.0,
        "coverage_proof_sealed": False,
        "energy_j": round(total_j, 2),
        "energy_wh": round(total_j / 3600.0, 4),
        "idle_gpu_s": round(idle_gpu_s, 2),
        "util_mean_pct": round(util_weighted / util_weight, 2) if util_weight > 0.0 else None,
        "idle_alert_triggered": gap_aware_idle_alert,
    }


def _read_simgpu_claims_power(claims_dir: Path, gpu_count: int = 1) -> list[tuple[int, str, float, float]]:
    """Reads active `/run/simgpu/claims/*` files using the same rules as `dev-cluster/simgpu/nvidia-smi`."""
    host = os.uname().nodename
    utils = [0.0 for _ in range(gpu_count)]
    if claims_dir.is_dir():
        try:
            entries = list(claims_dir.iterdir())
        except OSError:
            entries = []
        for claim in entries:
            try:
                if not claim.is_file():
                    continue
                pid_str = claim.name
                if not pid_str.isdigit() or not Path(f"/proc/{pid_str}").is_dir():
                    continue
                parts = claim.read_text(encoding="utf-8", errors="replace").split()
            except OSError:
                continue
            if not parts or not parts[0].isdigit():
                continue
            gpu = int(parts[0])
            if gpu >= gpu_count:
                continue
            util = float(parts[2]) if len(parts) >= 3 and parts[2].isdigit() else DEFAULT_ACTIVE_UTIL_PCT
            utils[gpu] = min(100.0, utils[gpu] + util)
    rows = []
    for gpu in range(gpu_count):
        power_w = DEFAULT_ACTIVE_POWER_W if utils[gpu] > 0.0 else DEFAULT_IDLE_POWER_W
        rows.append((gpu, f"GPU-SIMULATED-{host}-{gpu}", utils[gpu], power_w))
    return rows


def run_nvml_ref_logger(
    out_path: Path,
    *,
    interval_s: float = 1.0,
    duration_s: float | None = None,
    simgpu_claims_dir: Path | None = None,
    simgpu_count: int = 1,
) -> int:
    """Runs a 1 Hz cumulative NVML energy reference logger (or simgpu fallback)."""
    stop_requested = False

    def _handle_stop(_signum: int, _frame: Any) -> None:
        nonlocal stop_requested
        stop_requested = True

    prev_sigterm = signal.signal(signal.SIGTERM, _handle_stop)
    prev_sigint = signal.signal(signal.SIGINT, _handle_stop)

    nvml = None
    nvml_handles: list[tuple[int, Any, str]] = []
    if simgpu_claims_dir is None:
        try:
            nvml = ctypes.CDLL("libnvidia-ml.so.1")
            if nvml.nvmlInit_v2() != 0:
                nvml = None
            else:
                count = ctypes.c_uint(0)
                if nvml.nvmlDeviceGetCount_v2(ctypes.byref(count)) == 0:
                    for idx in range(count.value):
                        handle = ctypes.c_void_p()
                        if nvml.nvmlDeviceGetHandleByIndex_v2(idx, ctypes.byref(handle)) == 0:
                            buf = ctypes.create_string_buffer(96)
                            uuid = (
                                buf.value.decode("utf-8", errors="replace")
                                if nvml.nvmlDeviceGetUUID(handle, buf, len(buf)) == 0
                                else str(idx)
                            )
                            nvml_handles.append((idx, handle, uuid))
        except OSError:
            nvml = None

    if nvml is None and simgpu_claims_dir is None:
        signal.signal(signal.SIGTERM, prev_sigterm)
        signal.signal(signal.SIGINT, prev_sigint)
        print("error: libnvidia-ml.so.1 unavailable and --simgpu-claims-dir not provided", file=sys.stderr)
        return 1

    class _NvmlUtil(ctypes.Structure):
        _fields_ = [("gpu", ctypes.c_uint), ("memory", ctypes.c_uint)]

    out_path.parent.mkdir(parents=True, exist_ok=True)
    start_mono = time.monotonic()
    prev_mono = start_mono
    sim_cum_mj: dict[int, float] = defaultdict(float)
    baseline_mj: dict[int, int] = {}

    try:
        with out_path.open("w", encoding="utf-8") as fh:
            tick = 0
            while not stop_requested:
                now_mono = time.monotonic()
                now_wall = time.time()
                if duration_s is not None and (now_mono - start_mono) >= duration_s:
                    break
                if nvml is not None:
                    for idx, handle, uuid in nvml_handles:
                        energy_mj = ctypes.c_ulonglong(0)
                        has_energy = (
                            nvml.nvmlDeviceGetTotalEnergyConsumption(handle, ctypes.byref(energy_mj))
                            == 0
                        )
                        power_mw = ctypes.c_uint(0)
                        has_power = nvml.nvmlDeviceGetPowerUsage(handle, ctypes.byref(power_mw)) == 0
                        util = _NvmlUtil()
                        has_util = nvml.nvmlDeviceGetUtilizationRates(handle, ctypes.byref(util)) == 0
                        delta_j = None
                        if has_energy:
                            base = baseline_mj.setdefault(idx, energy_mj.value)
                            delta_j = round((energy_mj.value - base) / 1000.0, 4)
                        row = {
                            "ts_unix": round(now_wall, 3),
                            "monotonic_s": round(now_mono - start_mono, 3),
                            "gpu_index": idx,
                            "uuid": uuid,
                            "source": "nvml",
                            "total_energy_mj": energy_mj.value if has_energy else None,
                            "delta_energy_j": delta_j,
                            "power_mw": power_mw.value if has_power else None,
                            "util_gpu_pct": util.gpu if has_util else None,
                        }
                        fh.write(json.dumps(row) + "\n")
                else:
                    assert simgpu_claims_dir is not None
                    dt_s = max(0.0, now_mono - prev_mono) if tick > 0 else 0.0
                    for idx, uuid, util_pct, power_w in _read_simgpu_claims_power(
                        simgpu_claims_dir, gpu_count=simgpu_count
                    ):
                        sim_cum_mj[idx] += power_w * dt_s * 1000.0
                        row = {
                            "ts_unix": round(now_wall, 3),
                            "monotonic_s": round(now_mono - start_mono, 3),
                            "gpu_index": idx,
                            "uuid": uuid,
                            "source": "simgpu_claims",
                            "total_energy_mj": round(sim_cum_mj[idx]),
                            "delta_energy_j": round(sim_cum_mj[idx] / 1000.0, 4),
                            "power_mw": round(power_w * 1000.0),
                            "util_gpu_pct": util_pct,
                        }
                        fh.write(json.dumps(row) + "\n")
                fh.flush()
                prev_mono = now_mono
                tick += 1
                next_tick = start_mono + tick * interval_s
                if duration_s is not None:
                    deadline = start_mono + duration_s
                    next_tick = min(next_tick, deadline)
                while not stop_requested:
                    sleep_for = next_tick - time.monotonic()
                    if sleep_for <= 0:
                        break
                    time.sleep(min(sleep_for, 0.25))
    finally:
        signal.signal(signal.SIGTERM, prev_sigterm)
        signal.signal(signal.SIGINT, prev_sigint)
        if nvml is not None:
            nvml.nvmlShutdown()
    return 0


def _interp_cumulative_mj(
    energy_rows: Sequence[dict[str, Any]],
    target_ts: float,
) -> tuple[float, float]:
    """Linearly interpolates cumulative `total_energy_mj` at `target_ts` (clamped to endpoints)."""
    first_ts = float(energy_rows[0]["ts_unix"])
    first_e = float(energy_rows[0]["total_energy_mj"])
    if target_ts <= first_ts:
        return first_ts, first_e
    last_ts = float(energy_rows[-1]["ts_unix"])
    last_e = float(energy_rows[-1]["total_energy_mj"])
    if target_ts >= last_ts:
        return last_ts, last_e
    for left, right in itertools.pairwise(energy_rows):
        t0 = float(left["ts_unix"])
        t1 = float(right["ts_unix"])
        if t0 <= target_ts <= t1:
            e0 = float(left["total_energy_mj"])
            e1 = float(right["total_energy_mj"])
            if t1 <= t0:
                return target_ts, e1
            frac = (target_ts - t0) / (t1 - t0)
            return target_ts, e0 + frac * (e1 - e0)
    return last_ts, last_e


def nvml_ref_summary(
    path: Path,
    *,
    start_s: float | None = None,
    end_s: float | None = None,
) -> dict[str, Any]:
    """Summarizes an `nvml-ref` JSONL trace: edge-interpolated window energy and 1 Hz cadence."""
    per_gpu_all: dict[int, list[dict[str, Any]]] = defaultdict(list)
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            text = line.strip()
            if not text:
                continue
            try:
                row = json.loads(text)
            except json.JSONDecodeError:
                continue
            ts = _parse_float(row.get("ts_unix"))
            if ts is None:
                continue
            idx = int(row.get("gpu_index", 0))
            per_gpu_all[idx].append(row)

    total_energy_j = 0.0
    total_samples = 0
    unique_energy_steps = 0
    max_flat_streak_s = 0.0
    dt_values: list[float] = []
    window_lo: float | None = None
    window_hi: float | None = None
    sources: set[str] = set()
    edge_interpolated = False
    clamped = False
    counter_reset = False

    for idx in sorted(per_gpu_all):
        all_rows = sorted(per_gpu_all[idx], key=lambda r: float(r["ts_unix"]))
        in_window = [
            r
            for r in all_rows
            if (start_s is None or float(r["ts_unix"]) >= start_s)
            and (end_s is None or float(r["ts_unix"]) <= end_s)
        ]
        total_samples += len(in_window)
        for row in in_window:
            if row.get("source"):
                sources.add(str(row["source"]))

        all_energy_rows = [r for r in all_rows if _parse_float(r.get("total_energy_mj")) is not None]
        win_energy_rows = [r for r in in_window if _parse_float(r.get("total_energy_mj")) is not None]

        if len(all_energy_rows) >= 2:
            if start_s is not None or end_s is not None:
                req_lo = start_s if start_s is not None else float(all_energy_rows[0]["ts_unix"])
                req_hi = end_s if end_s is not None else float(all_energy_rows[-1]["ts_unix"])
                if req_hi > req_lo:
                    t0, e0 = _interp_cumulative_mj(all_energy_rows, req_lo)
                    t1, e1 = _interp_cumulative_mj(all_energy_rows, req_hi)
                    if t0 > req_lo or t1 < req_hi:
                        clamped = True
                    window_lo = t0 if window_lo is None else min(window_lo, t0)
                    window_hi = t1 if window_hi is None else max(window_hi, t1)
                    if e1 >= e0:
                        total_energy_j += (e1 - e0) / 1000.0
                    else:
                        counter_reset = True
                    edge_interpolated = True
            elif len(win_energy_rows) >= 2:
                first_ts = float(win_energy_rows[0]["ts_unix"])
                last_ts = float(win_energy_rows[-1]["ts_unix"])
                window_lo = first_ts if window_lo is None else min(window_lo, first_ts)
                window_hi = last_ts if window_hi is None else max(window_hi, last_ts)
                e0 = float(win_energy_rows[0]["total_energy_mj"])
                e1 = float(win_energy_rows[-1]["total_energy_mj"])
                if e1 >= e0:
                    total_energy_j += (e1 - e0) / 1000.0
                else:
                    counter_reset = True
        elif in_window:
            first_ts = float(in_window[0]["ts_unix"])
            last_ts = float(in_window[-1]["ts_unix"])
            window_lo = first_ts if window_lo is None else min(window_lo, first_ts)
            window_hi = last_ts if window_hi is None else max(window_hi, last_ts)

        if len(win_energy_rows) >= 2:
            flat_start: float | None = None
            prev_e = float(win_energy_rows[0]["total_energy_mj"])
            for prev_r, cur_r in itertools.pairwise(win_energy_rows):
                dt_s = float(cur_r["ts_unix"]) - float(prev_r["ts_unix"])
                if dt_s > 0.0:
                    dt_values.append(dt_s)
                cur_e = float(cur_r["total_energy_mj"])
                if cur_e > prev_e:
                    unique_energy_steps += 1
                    flat_start = None
                else:
                    if flat_start is None:
                        flat_start = float(prev_r["ts_unix"])
                    max_flat_streak_s = max(max_flat_streak_s, float(cur_r["ts_unix"]) - flat_start)
                prev_e = cur_e

    mean_step_s = (sum(dt_values) / len(dt_values)) if dt_values else None
    span_s = (window_hi - window_lo) if (window_lo is not None and window_hi is not None) else 0.0
    smooth_1hz = (
        len(dt_values) >= 2
        and unique_energy_steps >= max(1, int(0.6 * len(dt_values)))
        and max_flat_streak_s <= 2.5
    )
    return {
        "sources": sorted(sources),
        "gpu_count": len(per_gpu_all),
        "sample_count": total_samples,
        "window_start_s": round(window_lo, 3) if window_lo is not None else None,
        "window_end_s": round(window_hi, 3) if window_hi is not None else None,
        "span_s": round(span_s, 3),
        "edge_interpolated": edge_interpolated,
        "clamped": clamped,
        "counter_reset": counter_reset,
        "energy_j": round(total_energy_j, 2),
        "energy_wh": round(total_energy_j / 3600.0, 4),
        "mean_step_s": round(mean_step_s, 3) if mean_step_s is not None else None,
        "unique_energy_steps": unique_energy_steps,
        "max_flat_streak_s": round(max_flat_streak_s, 3),
        "smooth_1hz": smooth_1hz,
    }


def extract_report_payload(report_html_path: Path | str) -> dict[str, Any]:
    """Extracts the embedded `hpc-report-data` JSON payload from an `hpc-compose` HTML report."""
    text = Path(report_html_path).read_text(encoding="utf-8", errors="replace")
    marker = '<script id="hpc-report-data" type="application/json">'
    start = text.find(marker)
    if start < 0:
        return {}
    payload_start = start + len(marker)
    end = text.find("</script>", payload_start)
    if end < 0:
        return {}
    raw_json = text[payload_start:end].strip()
    if not raw_json:
        return {}
    try:
        parsed = json.loads(raw_json)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def extract_report_inclusions(report_html_path: Path | str) -> dict[str, dict[str, Any]]:
    """Extracts `run_inclusions` keyed by `job_id` from an `hpc-compose` HTML report."""
    payload = extract_report_payload(report_html_path)
    if not payload:
        return {}
    raw_items = payload.get("run_inclusions")
    if raw_items is None and isinstance(payload.get("model"), dict):
        raw_items = payload["model"].get("run_inclusions")
    inclusions: dict[str, dict[str, Any]] = {}
    for item in raw_items or []:
        if isinstance(item, dict) and item.get("job_id") is not None:
            inclusions[str(item["job_id"])] = item
    return inclusions


def reported_coverage_ratio(reported: dict[str, Any]) -> float | None:
    """Returns explicit `coverage_ratio`, or derives `observed_s / (observed_s + uncovered_s)`."""
    cov_ratio = _parse_float(reported.get("coverage_ratio"))
    if cov_ratio is not None:
        return cov_ratio
    rep_observed = _parse_float(reported.get("observed_s"))
    rep_uncovered = _parse_float(reported.get("uncovered_s"))
    if rep_observed is not None and rep_uncovered is not None:
        denom = rep_observed + rep_uncovered
        return (rep_observed / denom) if denom > 0.0 else 0.0
    return None


def careful_manual_excluded(
    reported: dict[str, Any],
    *,
    uptime_threshold: float = 0.95,
) -> bool | None:
    """Evaluates the 95% coverage exclusion rule for a careful gap-aware manual script.

    Returns `True` when `coverage_ratio < uptime_threshold`, `False` when `>= uptime_threshold`,
    and `None` when coverage cannot be determined from `reported`.
    """
    cov_ratio = reported_coverage_ratio(reported)
    if cov_ratio is None:
        return None
    return cov_ratio < uptime_threshold


def score_validity_rule(
    *,
    truth_energy_j: float,
    reported: dict[str, Any],
    injected_gap_s: float,
    expected_interval_s: float,
    uptime_threshold: float = 0.95,
    energy_tolerance_j: float | None = None,
    max_power_w: float = 450.0,
    quantization_s: float = 1.0,
    sampler_timeout_s: float = 2.0,
    excluded_by_pipeline: bool | None = None,
) -> dict[str, Any]:
    """Evaluates the pre-registered 3-part fault-time validity rule on a single method report.

    1. `bound_sound`: reported energy does not exceed truth beyond pre-registered quantization
       tolerance (`max_power_w * quantization_s` by default, or explicit `energy_tolerance_j`).
    2. `disclosure_accurate`: disclosed `uncovered_s` matches `injected_gap_s` within
       `expected_interval_s + sampler_timeout_s + 1.0` (fixed-delay tick + timeout).
    3. `gated_excluded`: observed from the pipeline's actual comparison exclusion gate
       (`excluded_by_pipeline`, parsed from `hpc-compose` `report.html` `run_inclusions`
       where `DEFAULT_INCLUSION_MIN_COVERAGE = 0.95`, or evaluated via the identical 95%
       coverage rule on a careful manual script), never hardcoded tautologically.
    """
    rep_energy = _parse_float(reported.get("energy_j"))
    rep_uncovered = _parse_float(reported.get("uncovered_s"))
    cov_ratio = reported_coverage_ratio(reported)

    tol_j = float(energy_tolerance_j) if energy_tolerance_j is not None else float(max_power_w) * float(quantization_s)
    bound_sound = rep_energy is not None and rep_energy <= float(truth_energy_j) + tol_j
    gap_tol = float(expected_interval_s) + float(sampler_timeout_s) + 1.0
    disclosure_accurate = (
        rep_uncovered is not None and abs(rep_uncovered - float(injected_gap_s)) <= gap_tol
    )
    gated_excluded = bool(excluded_by_pipeline) if excluded_by_pipeline is not None else False
    below_threshold = cov_ratio is not None and cov_ratio < uptime_threshold
    return {
        "bound_sound": bound_sound,
        "disclosure_accurate": disclosure_accurate,
        "gated_excluded": gated_excluded,
        "gate_observed": excluded_by_pipeline is not None,
        "below_uptime_threshold": below_threshold,
        "all_passed": bound_sound and disclosure_accurate and gated_excluded,
        "reported_energy_j": rep_energy,
        "truth_energy_j": round(float(truth_energy_j), 2),
        "energy_tolerance_j": round(tol_j, 2),
        "disclosure_tolerance_s": round(gap_tol, 2),
        "energy_error_j": round(rep_energy - float(truth_energy_j), 2) if rep_energy is not None else None,
        "disclosed_uncovered_s": rep_uncovered,
        "injected_gap_s": round(float(injected_gap_s), 2),
        "coverage_ratio": round(cov_ratio, 4) if cov_ratio is not None else None,
    }


def compare_reports(
    *,
    samples: Sequence[GpuSample],
    expected_interval_s: float,
    hpc_expected_interval_s: float | None = None,
    hpc_stats_json: dict[str, Any] | None = None,
    hpc_excluded_by_pipeline: bool | None = None,
    truth: dict[str, Any] | None = None,
    watchdog_window_s: float | None = None,
    injected_gap_s: float | None = None,
    energy_tolerance_j: float | None = None,
    sampler_timeout_s: float = 2.0,
) -> dict[str, Any]:
    """Builds a side-by-side comparison dict matching fault-time validity tables."""
    wall_s = None
    hpc_block: dict[str, Any] | None = None
    if hpc_stats_json is not None:
        summary = hpc_stats_json.get("summary") or {}
        wall_s = summary.get("wall_seconds")
        collectors = (hpc_stats_json.get("sampler") or {}).get("collectors") or []
        gpu_cov = next((c.get("coverage") for c in collectors if c.get("name") == "gpu"), None)
        watchdog = hpc_stats_json.get("watchdog") or {}
        hpc_block = {
            "energy_j": summary.get("gpu_energy_joules"),
            "energy_wh": summary.get("gpu_energy_wh"),
            "idle_gpu_s": summary.get("idle_gpu_seconds"),
            "observed_s": summary.get("observed_seconds"),
            "uncovered_s": summary.get("uncovered_seconds"),
            "coverage_ratio": summary.get("coverage_ratio"),
            "unobserved_tail_s": summary.get("unobserved_tail_seconds"),
            "attempt_scope": summary.get("attempt_scope"),
            "skipped_jsonl_lines": summary.get("skipped_jsonl_lines"),
            "gpu_energy_basis": summary.get("gpu_energy_basis"),
            "gpu_coverage": gpu_cov,
            "watchdog_warnings": [
                obs
                for obs in (watchdog.get("observations") or [])
                if isinstance(obs, dict) and obs.get("status") == "warning"
            ],
        }
    naive = analyze_manual_naive(samples, watchdog_window_s=watchdog_window_s)
    gap_aware = analyze_manual_gap_aware(
        samples,
        expected_interval_s=expected_interval_s,
        wall_s=float(wall_s) if wall_s is not None else None,
        watchdog_window_s=watchdog_window_s,
    )
    out: dict[str, Any] = {
        "truth": truth,
        "manual_naive": naive,
        "manual_gap_aware": gap_aware,
        "hpc_compose": hpc_block,
    }
    truth_j = _parse_float((truth or {}).get("energy_j"))
    if truth_j is not None and injected_gap_s is not None:
        hpc_iv = hpc_expected_interval_s if hpc_expected_interval_s is not None else expected_interval_s
        out["validity_scores"] = {
            "manual_naive": score_validity_rule(
                truth_energy_j=truth_j,
                reported=naive,
                injected_gap_s=injected_gap_s,
                expected_interval_s=expected_interval_s,
                energy_tolerance_j=energy_tolerance_j,
                sampler_timeout_s=sampler_timeout_s,
                excluded_by_pipeline=False,
            ),
            "manual_gap_aware": score_validity_rule(
                truth_energy_j=truth_j,
                reported=gap_aware,
                injected_gap_s=injected_gap_s,
                expected_interval_s=expected_interval_s,
                energy_tolerance_j=energy_tolerance_j,
                sampler_timeout_s=sampler_timeout_s,
                excluded_by_pipeline=careful_manual_excluded(gap_aware),
            ),
            "hpc_compose": (
                score_validity_rule(
                    truth_energy_j=truth_j,
                    reported=hpc_block,
                    injected_gap_s=injected_gap_s,
                    expected_interval_s=hpc_iv,
                    energy_tolerance_j=energy_tolerance_j,
                    sampler_timeout_s=sampler_timeout_s,
                    excluded_by_pipeline=hpc_excluded_by_pipeline,
                )
                if hpc_block is not None
                else None
            ),
        }
    return out


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="hpc-compose evaluation baselines & NVML reference logger")
    sub = parser.add_subparsers(dest="cmd", required=True)

    ref = sub.add_parser("nvml-ref", help="Run 1 Hz cumulative NVML energy logger")
    ref.add_argument("--out", type=Path, required=True)
    ref.add_argument("--interval", type=float, default=1.0)
    ref.add_argument("--duration", type=float, default=None)
    ref.add_argument("--simgpu-claims-dir", type=Path, default=None)
    ref.add_argument("--simgpu-count", type=int, default=1)

    cmp_p = sub.add_parser("compare", help="Compare manual baselines against hpc-compose stats JSON")
    sample_src = cmp_p.add_mutually_exclusive_group(required=True)
    sample_src.add_argument("--manual-csv", type=Path, default=None)
    sample_src.add_argument("--gpu-jsonl", type=Path, default=None)
    cmp_p.add_argument("--hpc-stats-json", type=Path, default=None)
    cmp_p.add_argument("--truth-json", type=Path, default=None)
    cmp_p.add_argument("--expected-interval", type=float, default=2.0)
    cmp_p.add_argument("--watchdog-window", type=float, default=None)
    cmp_p.add_argument("--injected-gap-s", type=float, default=None)
    cmp_p.add_argument(
        "--naive-tz",
        choices=("local", "utc"),
        default="local",
        help="Timezone assumed for naive nvidia-smi CSV timestamps (default: local; use utc when launched with TZ=UTC)",
    )
    cmp_p.add_argument("--out", type=Path, default=None)

    sum_p = sub.add_parser("nvml-summary", help="Summarize an nvml-ref JSONL file (energy & 1 Hz cadence)")
    sum_p.add_argument("--in", dest="in_path", type=Path, required=True)
    sum_p.add_argument("--start-s", type=float, default=None)
    sum_p.add_argument("--end-s", type=float, default=None)
    sum_p.add_argument("--out", type=Path, default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.cmd == "nvml-ref":
        return run_nvml_ref_logger(
            args.out,
            interval_s=args.interval,
            duration_s=args.duration,
            simgpu_claims_dir=args.simgpu_claims_dir,
            simgpu_count=args.simgpu_count,
        )
    if args.cmd == "compare":
        if args.manual_csv is not None:
            naive_tz = dt.UTC if args.naive_tz == "utc" else None
            samples = load_nvidia_smi_csv(args.manual_csv, naive_tz=naive_tz)
        else:
            assert args.gpu_jsonl is not None
            samples = load_gpu_jsonl(args.gpu_jsonl)
        hpc_stats = (
            json.loads(args.hpc_stats_json.read_text(encoding="utf-8"))
            if args.hpc_stats_json is not None
            else None
        )
        truth = (
            json.loads(args.truth_json.read_text(encoding="utf-8"))
            if args.truth_json is not None
            else None
        )
        result = compare_reports(
            samples=samples,
            expected_interval_s=args.expected_interval,
            hpc_stats_json=hpc_stats,
            truth=truth,
            watchdog_window_s=args.watchdog_window,
            injected_gap_s=args.injected_gap_s,
        )
        rendered = json.dumps(result, indent=2) + "\n"
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(rendered, encoding="utf-8")
        else:
            sys.stdout.write(rendered)
        return 0
    if args.cmd == "nvml-summary":
        result = nvml_ref_summary(args.in_path, start_s=args.start_s, end_s=args.end_s)
        rendered = json.dumps(result, indent=2) + "\n"
        if args.out is not None:
            args.out.parent.mkdir(parents=True, exist_ok=True)
            args.out.write_text(rendered, encoding="utf-8")
        else:
            sys.stdout.write(rendered)
        return 0
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
