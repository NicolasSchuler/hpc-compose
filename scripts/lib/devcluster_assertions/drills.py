"""Evaluation drill contract assertions and structured report aggregation."""

from __future__ import annotations

import datetime as dt
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from .common import load_json, require, write_json_report

DRILL_META: dict[str, tuple[str, str]] = {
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


def drill_write_failure(out_path: Path, rep: int, job_id: str, reason: str) -> None:
    payload = {
        "rep": rep,
        "passed": False,
        "job_id": job_id or None,
        "error": reason,
    }
    write_json_report(out_path, payload)


def drill_analytic_truth(manual_csv: Path, schedule_txt: Path, out_path: Path) -> None:
    scripts_dir = str(Path(__file__).resolve().parents[2])
    if scripts_dir not in sys.path:
        sys.path.insert(0, scripts_dir)
    import eval_baselines

    samples = eval_baselines.load_nvidia_smi_csv(manual_csv, naive_tz=dt.UTC)
    require(bool(samples), "manual.csv produced no samples")
    t_start, t_claim_end, t_end = (
        float(x) for x in schedule_txt.read_text(encoding="utf-8").split()
    )
    first_ts = min(s.ts for s in samples)
    last_ts = max(s.ts for s in samples)
    devices = sorted({(s.node, s.device_id) for s in samples})
    require(bool(devices), "manual.csv had no devices")
    active_truth = eval_baselines.analytic_truth(
        first_ts, last_ts, [(min(first_ts, t_start), t_claim_end)], gpu_count=1
    )
    idle_gpu_count = max(0, len(devices) - 1)
    idle_truth = (
        eval_baselines.analytic_truth(first_ts, last_ts, [], gpu_count=idle_gpu_count)
        if idle_gpu_count
        else {"energy_j": 0.0, "idle_gpu_s": 0.0}
    )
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
    write_json_report(out_path, truth)


def _finalize_drill_record(out_path: Path, record: dict[str, Any], errors: list[str]) -> int:
    if errors:
        record["errors"] = errors
    write_json_report(out_path, record)
    if errors:
        for msg in errors:
            print(msg, file=sys.stderr)
        return 1
    return 0


def drill_check_load_blackout(
    compare_path: Path,
    compare_manual_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    data = load_json(compare_path)
    mdata = load_json(compare_manual_path)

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

    errors: list[str] = []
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
        errors.append(
            f"expected naive bridging > gap-excluded on gpu.jsonl: naive={naive_jsonl} gap={gap_jsonl}"
        )
    if hpc_e is not None and not (naive_jsonl["energy_j"] > hpc_e):
        errors.append(
            f"expected naive bridging > outage-excluded hpc energy: naive={naive_jsonl} hpc={hpc}"
        )
    if not (
        manual_gap["gap_count"] >= 1
        and manual_gap["uncovered_s"] > 0
        and manual_gap["degraded"] is True
    ):
        errors.append(f"manual.csv logger must experience blackout: {manual_gap}")
    if not (manual_naive_e > manual_gap_e):
        errors.append(
            f"expected manual.csv naive > gap-excluded: naive={manual_naive} gap={manual_gap}"
        )
    if hpc_e is not None and not (manual_naive_e > hpc_e):
        errors.append(f"expected manual.csv naive > hpc energy: naive={manual_naive} hpc={hpc}")
    if hpc_e is not None and not (hpc_e <= truth_e + 450.0):
        errors.append(
            f"expected hpc energy <= truth + 450 J (lower-bound soundness): hpc={hpc_e} truth={truth_e}"
        )
    if not (abs(manual_naive_e - truth_e) > 100.0):
        errors.append(
            f"expected manual.csv naive to diverge >100 J from truth: naive={manual_naive} truth={truth}"
        )
    if not (manual_naive["uncovered_s"] == 0.0 and manual_naive["degraded"] is False):
        errors.append(f"naive baseline should not disclose outage: {manual_naive}")

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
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
    return _finalize_drill_record(out_path, record, errors)


def drill_check_multinode_watchdog(
    stats_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    stats = load_json(stats_path)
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

    errors: list[str] = []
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
        errors.append(
            f"watchdog must suppress allocation-wide GPU idle alert on partial coverage: {obs}"
        )

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "expected_nodes": expected_nodes,
        "observed_nodes": observed_nodes,
        "degraded": degraded,
        "gpu_idle_warnings": len(gpu_idle_warns),
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_check_walltime_kill(
    status_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    st = load_json(status_path)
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

    errors: list[str] = []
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

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "scheduler_state": scheduler_state,
        "stale_active_services": stale_active,
        "verification_errors": len(errs),
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_check_lifecycle_recovery(
    ps_path: Path,
    *,
    rep: int,
    job_id: str,
    graceful_job_id: str,
    manifest_ok: bool,
    partial_ok: bool,
    status_ok: bool,
    salvaged_bytes: int,
    out_path: Path,
) -> int:
    ps = load_json(ps_path)
    by_name = {s["service_name"]: s for s in ps.get("services") or []}
    drv = by_name.get("driver") or {}
    srv = by_name.get("server") or {}
    driver_restart_count = drv.get("restart_count")
    server_restart_count = srv.get("restart_count")
    server_stop_reason = srv.get("stop_reason")

    errors: list[str] = []
    if driver_restart_count != 1:
        errors.append(f"expected driver restart_count == 1: {drv}")
    if server_restart_count != 0:
        errors.append(f"expected server restart_count == 0: {srv}")
    if server_stop_reason != "completed_trigger":
        errors.append(f"expected server stop_reason == completed_trigger: {srv}")
    if not manifest_ok:
        errors.append("cancel --graceful did not write artifacts/manifest.json")
    if not partial_ok or salvaged_bytes <= 0:
        errors.append(
            f"cancel --graceful did not salvage non-empty partial.txt (bytes={salvaged_bytes})"
        )
    if not status_ok:
        errors.append("cancel --graceful did not preserve tracked metadata")

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "graceful_job_id": graceful_job_id,
        "driver_restart_count": driver_restart_count,
        "server_restart_count": server_restart_count,
        "server_stop_reason": server_stop_reason,
        "salvaged_bytes": salvaged_bytes,
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_check_semantic_phases(
    events_path: Path,
    stats_path: Path,
    *,
    rep: int,
    job_id: str,
    out_path: Path,
) -> int:
    events_doc = load_json(events_path)
    stats_doc = load_json(stats_path)

    events = events_doc.get("events") or []
    entered = [
        e.get("phase") for e in events if e.get("kind") == "phase.entered" and e.get("phase")
    ]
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

    errors: list[str] = []
    if "warmup" not in entered or "eval" not in entered:
        errors.append(f"expected warmup and eval in phase.entered: {events}")
    if phases.get("source") != "declared":
        errors.append(f"expected declared phases source: {phases}")
    if not conserved:
        errors.append(f"conservation check failed: {cons}")

    record: dict[str, Any] = {
        "rep": rep,
        "passed": len(errors) == 0,
        "job_id": job_id,
        "entered_phases": entered,
        "conserved_within_tolerance": conserved,
        "conservation_diff_j": conservation_diff_j,
        "conservation_tolerance_j": conservation_tolerance_j,
    }
    return _finalize_drill_record(out_path, record, errors)


def drill_aggregate_report(
    host_dir: Path,
    out_path: Path,
    *,
    tool_version: str,
    timestamp_utc: str,
    reps: int,
    selected_drills: Sequence[str],
) -> dict[str, Any]:
    drills_out: list[dict[str, Any]] = []
    all_passed = True
    for drill_id in selected_drills:
        scenario, tier = DRILL_META[drill_id]
        rep_rows: list[dict[str, Any]] = []
        for rep in range(1, reps + 1):
            rep_file = host_dir / drill_id / f"rep-{rep}" / "rep_result.json"
            if rep_file.is_file():
                row = json.loads(rep_file.read_text(encoding="utf-8"))
            else:
                row = {
                    "rep": rep,
                    "passed": False,
                    "job_id": None,
                    "error": "missing repetition output",
                }
            rep_rows.append(row)
        passed_reps = sum(1 for r in rep_rows if r.get("passed") is True)
        if passed_reps != reps:
            all_passed = False
        drills_out.append(
            {
                "id": drill_id,
                "scenario": scenario,
                "tier": tier,
                "passed_reps": passed_reps,
                "total_reps": reps,
                "repetitions": rep_rows,
            }
        )

    report: dict[str, Any] = {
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
    return report
