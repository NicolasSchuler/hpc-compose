"""Validation for structured per-repetition and legacy dev-cluster lifecycle reports.

Pure Python 3.11+ stdlib only.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Any

from .models import LifecycleDrillSummary, LifecycleSummary

_NON_NEGATIVE_METRIC_KEYS: tuple[str, ...] = (
    "observed_s",
    "uncovered_s",
    "hpc_uncovered_s",
    "wall_s",
    "duration_s",
    "salvaged_artifact_count",
    "salvaged_bytes",
    "phase_event_count",
    "reconciled_count",
    "hpc_energy_j",
    "analytic_truth_j",
    "truth_energy_j",
    "manual_naive_energy_j",
    "manual_gap_aware_energy_j",
)

_ZERO_REQUIRED_INT_KEYS: tuple[str, ...] = (
    "stale_active_services",
    "verification_errors",
    "gpu_idle_warnings",
    "server_restart_count",
)

_TRUE_REQUIRED_BOOL_KEYS: tuple[str, ...] = (
    "outage_excluded",
    "conserved_within_tolerance",
)


def _is_real_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def _require_object(value: Any, message: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(message)  # noqa: TRY004  # documented ValueError contract for invalid payloads
    return value


def _validate_legacy_list(payload: list[Any]) -> LifecycleSummary | None:
    if not payload:
        return None
    drills_out: list[LifecycleDrillSummary] = []
    passed_drills = 0
    rep_counts: set[int] = set()
    for idx, raw_item in enumerate(payload):
        item = _require_object(raw_item, f"legacy lifecycle row {idx} must be a JSON object")
        res_str = str(item.get("result") or "")
        passed_flag = item.get("passed")
        if isinstance(passed_flag, bool):
            ok = passed_flag
        else:
            match = re.match(r"^\s*(\d+)\s*/\s*(\d+)\b", res_str)
            if match:
                num, den = int(match.group(1)), int(match.group(2))
                ok = den > 0 and num == den
                if den > 0:
                    rep_counts.add(den)
            else:
                ok = bool(res_str) and "fail" not in res_str.lower()
        if ok:
            passed_drills += 1
        drills_out.append(
            LifecycleDrillSummary(
                id=str(item.get("id") or f"drill_{idx + 1}"),
                scenario=str(item.get("scenario") or ""),
                tier=str(item.get("tier") or ""),
                passed=ok,
                result=res_str,
            )
        )
    reps = next(iter(rep_counts)) if len(rep_counts) == 1 else None
    return LifecycleSummary(
        format="legacy_list",
        tool_version=None,
        reps=reps,
        drills_total=len(payload),
        drills_passed=passed_drills,
        repetitions_total=(reps * len(payload)) if reps is not None else None,
        repetitions_passed=(reps * passed_drills) if reps is not None else None,
        all_passed=passed_drills == len(payload),
        drills=tuple(drills_out),
    )


def _merge_and_check_finiteness(
    drill_id: str, r_idx: int, rep: Mapping[str, Any]
) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    nested_metrics = rep.get("metrics")
    if nested_metrics is not None:
        if not isinstance(nested_metrics, dict):
            raise ValueError(f"drill '{drill_id}' repetition[{r_idx}] 'metrics' must be an object")
        for key, val in nested_metrics.items():
            if _is_real_number(val) and not math.isfinite(float(val)):
                raise ValueError(f"drill '{drill_id}' rep[{r_idx}] non-finite metric '{key}'")
            merged[key] = val
    for key, val in rep.items():
        if _is_real_number(val) and not math.isfinite(float(val)):
            raise ValueError(f"drill '{drill_id}' rep[{r_idx}] non-finite field '{key}'")
        merged[key] = val
    return merged


def _check_basic_metric_invariants(
    drill_id: str, r_idx: int, metrics: Mapping[str, Any]
) -> None:
    for key in _NON_NEGATIVE_METRIC_KEYS:
        if (
            key in metrics
            and metrics[key] is not None
            and (not _is_real_number(metrics[key]) or float(metrics[key]) < 0.0)
        ):
            raise ValueError(
                f"drill '{drill_id}' rep[{r_idx}] invariant violated: {key}={metrics[key]!r} < 0"
            )
    for cov_key in ("coverage_ratio", "hpc_coverage_ratio"):
        if cov_key in metrics and metrics[cov_key] is not None:
            ratio = float(metrics[cov_key])
            if not (0.0 <= ratio <= 1.0):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] {cov_key}={ratio} outside [0, 1]"
                )
    for key in _ZERO_REQUIRED_INT_KEYS:
        if key in metrics and metrics[key] is not None and int(metrics[key]) != 0:
            raise ValueError(
                f"drill '{drill_id}' rep[{r_idx}] {key}={metrics[key]} != 0"
            )
    for key in _TRUE_REQUIRED_BOOL_KEYS:
        if key in metrics and metrics[key] is not True:
            raise ValueError(
                f"drill '{drill_id}' rep[{r_idx}] expected {key}=True, got {metrics[key]!r}"
            )
    if (
        "salvaged_bytes" in metrics
        and metrics["salvaged_bytes"] is not None
        and int(metrics["salvaged_bytes"]) <= 0
    ):
        raise ValueError(
            f"drill '{drill_id}' rep[{r_idx}] expected salvaged_bytes > 0, got {metrics['salvaged_bytes']!r}"
        )
    if (
        "driver_restart_count" in metrics
        and metrics["driver_restart_count"] is not None
        and int(metrics["driver_restart_count"]) < 1
    ):
        raise ValueError(
            f"drill '{drill_id}' rep[{r_idx}] expected driver_restart_count >= 1"
        )


def _check_node_and_energy_invariants(
    drill_id: str, r_idx: int, metrics: Mapping[str, Any]
) -> None:
    if (
        "observed_nodes" in metrics
        and "expected_nodes" in metrics
        and metrics["observed_nodes"] is not None
        and metrics["expected_nodes"] is not None
    ):
        obs_n = int(metrics["observed_nodes"])
        exp_n = int(metrics["expected_nodes"])
        if exp_n < 1 or not (0 <= obs_n <= exp_n):
            raise ValueError(
                f"drill '{drill_id}' rep[{r_idx}] invalid node counts observed={obs_n}, expected={exp_n}"
            )
        if drill_id == "multinode-watchdog" and not (exp_n >= 2 and obs_n < exp_n):
            raise ValueError(
                f"drill '{drill_id}' rep[{r_idx}] expected partial node coverage (obs < exp >= 2)"
            )
    for div_key in ("naive_divergence_j", "naive_abs_error_j"):
        if (
            div_key in metrics
            and metrics[div_key] is not None
            and float(metrics[div_key]) <= 0.0
        ):
            raise ValueError(
                f"drill '{drill_id}' rep[{r_idx}] expected positive {div_key}, got {metrics[div_key]!r}"
            )
    if (
        "manual_naive_error_j" in metrics
        and metrics["manual_naive_error_j"] is not None
        and abs(float(metrics["manual_naive_error_j"])) <= 100.0
    ):
        raise ValueError(
            f"drill '{drill_id}' rep[{r_idx}] expected |manual_naive_error_j| > 100 J, "
            f"got {metrics['manual_naive_error_j']!r}"
        )
    truth_key = "analytic_truth_j" if "analytic_truth_j" in metrics else "truth_energy_j"
    if (
        "hpc_energy_j" in metrics
        and truth_key in metrics
        and metrics["hpc_energy_j"] is not None
        and metrics[truth_key] is not None
    ):
        tol = float(metrics.get("energy_tolerance_j", 450.0))
        if float(metrics["hpc_energy_j"]) > float(metrics[truth_key]) + tol:
            raise ValueError(
                f"drill '{drill_id}' rep[{r_idx}] lower-bound violated: "
                f"hpc_energy_j={metrics['hpc_energy_j']} > {truth_key}={metrics[truth_key]} + {tol}"
            )
    cons_diff = metrics.get("conservation_diff_j")
    if cons_diff is None:
        cons_diff = metrics.get("conservation_delta_j")
    if (
        cons_diff is not None
        and "conservation_tolerance_j" in metrics
        and metrics["conservation_tolerance_j"] is not None
        and abs(float(cons_diff)) > float(metrics["conservation_tolerance_j"])
    ):
        raise ValueError(
            f"drill '{drill_id}' rep[{r_idx}] conservation diff exceeds tolerance: "
            f"{cons_diff} vs {metrics['conservation_tolerance_j']}"
        )
    if (
        "conservation_err_pct" in metrics
        and "conservation_tolerance_pct" in metrics
        and metrics["conservation_err_pct"] is not None
        and metrics["conservation_tolerance_pct"] is not None
        and abs(float(metrics["conservation_err_pct"]))
        > float(metrics["conservation_tolerance_pct"])
    ):
        raise ValueError(
            f"drill '{drill_id}' rep[{r_idx}] conservation_err_pct exceeds tolerance"
        )


def _validate_structured_drill(
    d_idx: int,
    raw_drill: Any,
    *,
    declared_reps: int | None,
) -> tuple[LifecycleDrillSummary, int]:
    drill = _require_object(raw_drill, f"drill[{d_idx}] must be an object")
    drill_id = str(drill.get("id") or drill.get("scenario") or "").strip()
    if not drill_id:
        raise ValueError(f"drill[{d_idx}] missing non-empty 'id' or 'scenario'")
    reps_list = drill.get("repetitions")
    if not isinstance(reps_list, list) or not reps_list:
        raise ValueError(f"drill '{drill_id}' must contain a non-empty 'repetitions' list")
    if declared_reps is not None and len(reps_list) != declared_reps:
        raise ValueError(
            f"drill '{drill_id}' has {len(reps_list)} repetitions, expected reps={declared_reps}"
        )
    if drill.get("total_reps") is not None and int(drill["total_reps"]) != len(reps_list):
        raise ValueError(
            f"drill '{drill_id}' total_reps={drill['total_reps']} != len(repetitions)={len(reps_list)}"
        )
    if drill.get("passed_reps") is not None and int(drill["passed_reps"]) != len(reps_list):
        raise ValueError(
            f"drill '{drill_id}' passed_reps={drill['passed_reps']} != len(repetitions)={len(reps_list)}"
        )

    seen_rep_nums: list[int] = []
    drill_passed_reps = 0
    for r_idx, raw_rep in enumerate(reps_list):
        rep = _require_object(raw_rep, f"drill '{drill_id}' repetition[{r_idx}] must be an object")
        if "rep" in rep:
            rnum = rep["rep"]
            if not isinstance(rnum, int) or isinstance(rnum, bool) or rnum < 1:
                raise ValueError(f"drill '{drill_id}' repetition[{r_idx}] invalid rep index {rnum!r}")
            seen_rep_nums.append(rnum)
        if rep.get("passed") is not True:
            raise ValueError(
                f"drill '{drill_id}' repetition {rep.get('rep', r_idx + 1)} failed "
                f"(passed={rep.get('passed')!r})"
            )
        merged_metrics = _merge_and_check_finiteness(drill_id, r_idx, rep)
        _check_basic_metric_invariants(drill_id, r_idx, merged_metrics)
        _check_node_and_energy_invariants(drill_id, r_idx, merged_metrics)
        drill_passed_reps += 1

    if seen_rep_nums and sorted(seen_rep_nums) != list(range(1, len(reps_list) + 1)):
        raise ValueError(
            f"drill '{drill_id}' repetition indices {seen_rep_nums} must be contiguous 1..{len(reps_list)}"
        )

    summary = LifecycleDrillSummary(
        id=drill_id,
        scenario=str(drill.get("scenario") or drill_id),
        tier=str(drill.get("tier") or "dev-cluster"),
        reps=len(reps_list),
        passed_reps=drill_passed_reps,
        passed=drill_passed_reps == len(reps_list),
    )
    return summary, len(reps_list)


def validate_lifecycle_payload(payload: Any) -> LifecycleSummary | None:
    """Validates `--lifecycle-json` in structured per-rep or legacy list format.

    Structured format:
      `{"tool_version": ..., "reps": N, "drills": [{"id": ..., "scenario": ..., "repetitions": [...]}]}`
    Raises `ValueError` if any structured drill or per-rep numeric invariant fails.
    """
    if payload is None:
        return None
    if isinstance(payload, list):
        return _validate_legacy_list(payload)
    obj = _require_object(
        payload, "lifecycle JSON must be a structured object or legacy list"
    )

    drills = obj.get("drills")
    if not isinstance(drills, list) or not drills:
        raise ValueError("structured lifecycle JSON must contain a non-empty 'drills' list")
    if "all_passed" in obj and obj["all_passed"] is not True:
        raise ValueError(f"structured lifecycle report has all_passed={obj['all_passed']!r}")

    declared_reps = obj.get("reps")
    if declared_reps is not None and (
        not isinstance(declared_reps, int) or isinstance(declared_reps, bool) or declared_reps < 1
    ):
        raise ValueError(f"structured lifecycle 'reps' must be a positive int, got {declared_reps!r}")

    drills_summary: list[LifecycleDrillSummary] = []
    total_reps = 0
    passed_reps = 0
    observed_rep_counts: set[int] = set()

    for d_idx, drill in enumerate(drills):
        summary, rep_count = _validate_structured_drill(
            d_idx, drill, declared_reps=declared_reps
        )
        observed_rep_counts.add(rep_count)
        drills_summary.append(summary)
        total_reps += rep_count
        passed_reps += summary.passed_reps or 0

    eff_reps = (
        declared_reps
        if declared_reps is not None
        else (next(iter(observed_rep_counts)) if len(observed_rep_counts) == 1 else None)
    )
    return LifecycleSummary(
        format="structured_per_rep",
        tool_version=obj.get("tool_version"),
        reps=eff_reps,
        drills_total=len(drills_summary),
        drills_passed=sum(1 for d in drills_summary if d.passed),
        repetitions_total=total_reps,
        repetitions_passed=passed_reps,
        all_passed=total_reps > 0 and passed_reps == total_reps,
        drills=tuple(drills_summary),
    )
