#!/usr/bin/env python3
"""Generate structured hardware/Slurm pilot pre-check reports for pilot_preflight.sh.

Pure Python 3.11+ stdlib only.

Subcommands:
  dry-run          Write and print the dry-run pilot_report.json skeleton.
  now-ns           Print a monotonic nanosecond timestamp (portable date +%s%N fallback).
  write-smoke-meta Write per-smoke-spec metadata JSON.
  summarize        Aggregate pilot probes into <out-dir>/pilot_report.json and print it.
"""

from __future__ import annotations

import argparse
import datetime as dt
import itertools
import json
import math
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any


def pct_linear(vals: Sequence[float], p: float) -> float | None:
    if not vals:
        return None
    ordered = sorted(float(v) for v in vals)
    if len(ordered) == 1:
        return round(ordered[0], 2)
    rank = (p / 100.0) * (len(ordered) - 1)
    lo, hi = math.floor(rank), math.ceil(rank)
    return round(ordered[lo] + (rank - lo) * (ordered[hi] - ordered[lo]), 2)


def build_dry_run_report(hpc_bin: str) -> dict[str, Any]:
    return {
        "mode": "dry_run",
        "hpc_compose_bin": hpc_bin,
        "checks": {
            "persistence_mode": {
                "status": "dry_run",
                "note": "Run on lab-gpu-server; enable via sudo nvidia-smi -pm 1",
            },
            "rapl_access": {
                "status": "dry_run",
                "note": "Verify read access to /sys/class/powercap/intel-rapl:0/energy_uj",
            },
            "acct_gather_energy_gpu": {
                "status": "dry_run",
                "note": "Verify pacman -Ql slurm-llnl | grep acct_gather_energy",
            },
            "nvml_1hz_cadence": {
                "status": "dry_run",
                "note": "Verify scripts/eval_baselines.py nvml-ref --duration 15",
            },
            "sampler_tick_gate": {
                "status": "dry_run",
                "recommended_interval_arms": ["1s_or_2s_pending_pilot", "5s", "30s"],
            },
            "vllm_phase_eval_smoke": {
                "status": "dry_run",
                "spec": "scripts/benchmark/specs/vllm-phase-eval.yaml",
            },
            "apptainer_portability_smoke": {
                "status": "dry_run",
                "spec": "scripts/benchmark/specs/apptainer-overlay.yaml",
            },
        },
    }


def _read_nonempty_lines(path: Path) -> list[str]:
    if not path.is_file():
        return []
    return [line.strip() for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _locate_gpu_jsonl(job_id: str, repo_root: Path, cwd: Path) -> Path | None:
    specs_dir = repo_root / "scripts" / "benchmark" / "specs"
    for rec_path in (
        specs_dir / ".hpc-compose" / "jobs" / f"{job_id}.json",
        cwd / ".hpc-compose" / "jobs" / f"{job_id}.json",
    ):
        if rec_path.is_file():
            try:
                rec = json.loads(rec_path.read_text(encoding="utf-8"))
                sdir = rec.get("submit_dir")
                if isinstance(sdir, str) and sdir:
                    cand = Path(sdir) / ".hpc-compose" / str(job_id) / "metrics" / "gpu.jsonl"
                    if cand.is_file():
                        return cand
            except (OSError, json.JSONDecodeError):
                pass
    for cand in (
        cwd / ".hpc-compose" / str(job_id) / "metrics" / "gpu.jsonl",
        specs_dir / ".hpc-compose" / str(job_id) / "metrics" / "gpu.jsonl",
    ):
        if cand.is_file():
            return cand
    return None


def _measure_gpu_jsonl_cadence(gpu_jsonl: Path) -> dict[str, float | None]:
    ts_vals: list[float] = []
    for line in gpu_jsonl.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
            raw_ts = row.get("sampled_at")
            if raw_ts:
                parsed = dt.datetime.fromisoformat(str(raw_ts))
                ts_vals.append(parsed.timestamp())
        except (ValueError, TypeError, json.JSONDecodeError):
            continue
    unique_ts = sorted(set(ts_vals))
    dts = [b - a for a, b in itertools.pairwise(unique_ts) if b > a]
    if not dts:
        return {}
    return {
        "in_job_gpu_dt_p50_s": pct_linear(dts, 50),
        "in_job_gpu_dt_p95_s": pct_linear(dts, 95),
        "in_job_gpu_dt_max_s": round(max(dts), 3),
    }


def inspect_smoke(
    out_dir: Path,
    label: str,
    repo_root: Path,
    *,
    cwd: Path | None = None,
) -> dict[str, Any]:
    meta_path = out_dir / f"{label}_meta.json"
    if not meta_path.is_file():
        return {"status": "skipped"}
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    stats_raw = meta.get("stats_json") or ""
    stats_path = Path(stats_raw) if stats_raw else None
    out: dict[str, Any] = {
        "status": meta.get("status"),
        "job_id": meta.get("job_id") or None,
        "final_state": meta.get("final_state") or None,
    }
    if stats_path is not None and stats_path.is_file() and stats_path.stat().st_size > 0:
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

    job_id = meta.get("job_id")
    if job_id:
        gpu_jsonl = _locate_gpu_jsonl(str(job_id), repo_root, cwd or Path.cwd())
        if gpu_jsonl is not None:
            out.update(_measure_gpu_jsonl_cadence(gpu_jsonl))
    return out


def build_live_report(
    out_dir: Path,
    *,
    hpc_version: str,
    nvml_status: str,
    repo_root: Path,
    cwd: Path | None = None,
) -> dict[str, Any]:
    gpu_lines = _read_nonempty_lines(out_dir / "gpu_state.csv")
    gpu_rows = [[col.strip().lower() for col in line.split(",")] for line in gpu_lines]
    persistence_enabled = bool(gpu_rows) and all(
        len(row) >= 4 and row[3] == "enabled" for row in gpu_rows
    )

    rapl_probe: dict[str, Any] = {}
    rapl_path = out_dir / "rapl_probe.json"
    if rapl_path.is_file():
        try:
            rapl_probe = json.loads(rapl_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            rapl_probe = {"available": False, "error": "invalid_json"}

    acct_lines = _read_nonempty_lines(out_dir / "acct_gather_energy_files.txt")
    has_acct_gpu = any("acct_gather_energy_gpu" in line for line in acct_lines)
    scontrol_lines = _read_nonempty_lines(out_dir / "scontrol_energy.txt")
    acct_energy_cfg: str | None = None
    for line in scontrol_lines:
        if line.lower().startswith("acctgatherenergytype"):
            parts = line.split("=", 1)
            if len(parts) == 2:
                acct_energy_cfg = parts[1].strip()
    acct_gpu_configured = bool(acct_energy_cfg and "gpu" in acct_energy_cfg.lower())

    nvml_sum: dict[str, Any] = {"status": nvml_status}
    nvml_summary_path = out_dir / "nvml_cadence_summary.json"
    if nvml_status == "ok" and nvml_summary_path.is_file():
        nvml_sum = {
            "status": "ok",
            **json.loads(nvml_summary_path.read_text(encoding="utf-8")),
        }

    ticks_ms = [
        int(line)
        for line in _read_nonempty_lines(out_dir / "sampler_tick_ms.txt")
        if line.isdigit()
    ]

    vllm_smoke = inspect_smoke(out_dir, "vllm_phase_eval_smoke", repo_root, cwd=cwd)
    apptainer_smoke = inspect_smoke(out_dir, "apptainer_portability_smoke", repo_root, cwd=cwd)

    p50_ms = pct_linear(ticks_ms, 50)
    p95_ms = pct_linear(ticks_ms, 95)
    max_ms = max(ticks_ms) if ticks_ms else None
    # Conservatively require idle probe < 500ms p95 / < 700ms max (reserving headroom for
    # in-job 8-CPU load and full write_metrics_meta forks), plus require in-job smoke
    # overshoot <= 1.0s if observed.
    in_job_ok = True
    if vllm_smoke.get("in_job_gpu_dt_p95_s") is not None:
        in_job_ok = float(vllm_smoke["in_job_gpu_dt_p95_s"]) <= 6.0
    use_1s = (
        (p95_ms is not None and p95_ms < 500.0)
        and (max_ms is not None and max_ms < 700.0)
        and in_job_ok
    )
    recommended_arms = ["1s", "5s", "30s"] if use_1s else ["2s", "5s", "30s"]

    return {
        "mode": "live",
        "hpc_compose_version": hpc_version,
        "checks": {
            "persistence_mode": {
                "pass": persistence_enabled,
                "raw": gpu_lines,
                "remediation": None if persistence_enabled else "Run: sudo nvidia-smi -pm 1",
            },
            "rapl_access": {
                **rapl_probe,
                "remediation": (
                    None
                    if rapl_probe.get("available")
                    else "Optional: grant read access via udev rule on /sys/class/powercap/intel-rapl:0/energy_uj (runner degrades gracefully if unavailable)"
                ),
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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    dry = sub.add_parser("dry-run", help="Write and print a dry-run pilot_report.json.")
    dry.add_argument("--out", type=Path, required=True)
    dry.add_argument("--hpc-bin", required=True)

    sub.add_parser("now-ns", help="Print monotonic nanosecond timestamp.")

    meta = sub.add_parser("write-smoke-meta", help="Write per-smoke metadata JSON.")
    meta.add_argument("--label", required=True)
    meta.add_argument("--spec", required=True)
    meta.add_argument("--status", required=True)
    meta.add_argument("--job-id", default="")
    meta.add_argument("--final-state", default="")
    meta.add_argument("--stats-json", required=True)
    meta.add_argument("--out", type=Path, required=True)

    summ = sub.add_parser("summarize", help="Aggregate probe outputs into pilot_report.json.")
    summ.add_argument("--out-dir", type=Path, required=True)
    summ.add_argument("--hpc-version", required=True)
    summ.add_argument("--nvml-status", required=True)
    summ.add_argument("--repo-root", type=Path, required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    if args.cmd == "now-ns":
        print(time.monotonic_ns())
        return 0

    if args.cmd == "dry-run":
        report = build_dry_run_report(args.hpc_bin)
        rendered = json.dumps(report, indent=2)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(rendered + "\n", encoding="utf-8")
        print(rendered)
        return 0

    if args.cmd == "write-smoke-meta":
        payload = {
            "label": args.label,
            "spec": args.spec,
            "status": args.status,
            "job_id": args.job_id,
            "final_state": args.final_state,
            "stats_json": args.stats_json,
        }
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(payload) + "\n", encoding="utf-8")
        return 0

    if args.cmd == "summarize":
        report = build_live_report(
            args.out_dir,
            hpc_version=args.hpc_version,
            nvml_status=args.nvml_status,
            repo_root=args.repo_root,
        )
        rendered = json.dumps(report, indent=2)
        report_path = args.out_dir / "pilot_report.json"
        report_path.write_text(rendered + "\n", encoding="utf-8")
        print(rendered)
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
