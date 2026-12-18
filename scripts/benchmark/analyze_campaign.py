#!/usr/bin/env python3
"""Deterministic statistical analysis & paper-table/macro generator for hpc-compose benchmarks.

Pure Python 3.11+ stdlib only. Consumes:
  - `campaign_manifest.json` produced by `run_campaign.py`
  - Exported `--archive-root` bundle (invoking `hpc-compose stats --summary --by-phase --format json`
    and reading `report.html` `run_inclusions` for real comparison-gate verification) OR pre-extracted
    `--stats-dir` + optional `--report-html`
  - Sealed out-of-band `truth/` directory (`nvml_ref.jsonl`, `manual.csv`, `results/latency_summary.json`, ...)
  - Optional `canary_audit.json` from `verify_integrity.py canary-audit`
  - Optional `lifecycle_rows.json` for Table 2 Group B (multi-node/lifecycle verification)

Emits:
  - `table1.json`, `table1.md`, `table1.tex` (perturbation, fidelity, cadence, controller RPCs)
  - `table2.json`, `table2.md`, `table2.tex` (Group A fault validity, Group B lifecycle, Group C integrity)
  - `phase_breakdown_data.json` (input to `plot_phase_breakdown.py`)
  - `paper_macros.tex` (`\\newcommand` values for direct `\\input{}` into `paper/main.tex`)
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import json
import math
from pathlib import Path
import subprocess
import sys
import tempfile
from typing import Any, Sequence

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_baselines  # noqa: E402

# Two-sided 95% Student's-t critical values (alpha = 0.05) across df = 1..1000.
_T_CRIT_95: dict[int, float] = {
    1: 12.7062, 2: 4.3027, 3: 3.1824, 4: 2.7764, 5: 2.5706,
    6: 2.4469, 7: 2.3646, 8: 2.3060, 9: 2.2622, 10: 2.2281,
    11: 2.2010, 12: 2.1788, 13: 2.1604, 14: 2.1448, 15: 2.1314,
    16: 2.1199, 17: 2.1098, 18: 2.1009, 19: 2.0930, 20: 2.0860,
    21: 2.0796, 22: 2.0739, 23: 2.0687, 24: 2.0639, 25: 2.0595,
    26: 2.0555, 27: 2.0518, 28: 2.0484, 29: 2.0452, 30: 2.0423,
    40: 2.0211, 50: 2.0086, 60: 2.0003, 80: 1.9901, 100: 1.9840,
    120: 1.9799, 240: 1.9699, 1000: 1.9623,
}


def t_crit_95(df: float) -> float:
    """Two-sided 95% Student's-t critical value via piecewise linear interpolation."""
    if df <= 1.0:
        return _T_CRIT_95[1]
    if df >= 1000.0:
        return 1.9600
    keys = sorted(_T_CRIT_95)
    for lo, hi in zip(keys, keys[1:]):
        if lo <= df <= hi:
            frac = (df - lo) / (hi - lo)
            return _T_CRIT_95[lo] + frac * (_T_CRIT_95[hi] - _T_CRIT_95[lo])
    return 1.9600


def mean_ci95(values: Sequence[float]) -> dict[str, Any]:
    """Computes mean, SD, and 95% Student's-t CI (for n >= 3) or observed range (for n == 2)."""
    vals = [float(v) for v in values if math.isfinite(float(v))]
    n = len(vals)
    if n == 0:
        return {"n": 0, "mean": None, "sd": None, "ci_lo": None, "ci_hi": None, "half_width": None, "interval_kind": "none"}
    mean = sum(vals) / n
    if n == 1:
        return {
            "n": 1,
            "mean": round(mean, 4),
            "sd": None,
            "ci_lo": round(mean, 4),
            "ci_hi": round(mean, 4),
            "half_width": 0.0,
            "interval_kind": "single",
        }
    var = sum((x - mean) ** 2 for x in vals) / (n - 1)
    sd = math.sqrt(max(0.0, var))
    if n == 2:
        lo, hi = min(vals), max(vals)
        return {
            "n": 2,
            "mean": round(mean, 4),
            "sd": round(sd, 4),
            "ci_lo": round(lo, 4),
            "ci_hi": round(hi, 4),
            "half_width": round((hi - lo) / 2.0, 4),
            "interval_kind": "observed_range",
        }
    hw = t_crit_95(n - 1) * (sd / math.sqrt(n))
    return {
        "n": n,
        "mean": round(mean, 4),
        "sd": round(sd, 4),
        "ci_lo": round(mean - hw, 4),
        "ci_hi": round(mean + hw, 4),
        "half_width": round(hw, 4),
        "interval_kind": "t_ci95",
    }


def welch_diff_ci95(
    treatment: Sequence[float],
    baseline: Sequence[float],
    *,
    equiv_margin: float | None = None,
) -> dict[str, Any]:
    """Computes Welch two-sample mean difference (treatment - baseline), 95% CI, and Hedges' g.

    When `equiv_margin` is provided, checks `[ci_lo, ci_hi] subseteq [-margin, +margin]`,
    which corresponds to conservative TOST equivalence at alpha = 0.025 per tail.
    """
    a = [float(x) for x in treatment if math.isfinite(float(x))]
    b = [float(x) for x in baseline if math.isfinite(float(x))]
    na, nb = len(a), len(b)
    if na == 0 or nb == 0:
        return {"delta": None, "ci_lo": None, "ci_hi": None, "half_width": None, "hedges_g": None, "equivalent": None}
    ma = sum(a) / na
    mb = sum(b) / nb
    delta = ma - mb
    if na < 2 or nb < 2:
        return {"delta": round(delta, 4), "ci_lo": None, "ci_hi": None, "half_width": None, "hedges_g": None, "equivalent": None}
    va = sum((x - ma) ** 2 for x in a) / (na - 1)
    vb = sum((x - mb) ** 2 for x in b) / (nb - 1)
    se2 = va / na + vb / nb
    se = math.sqrt(max(0.0, se2))
    if se == 0.0:
        hw = 0.0
    else:
        num = se2 ** 2
        den = ((va / na) ** 2) / (na - 1) + ((vb / nb) ** 2) / (nb - 1)
        df = num / den if den > 0.0 else float(na + nb - 2)
        hw = t_crit_95(df) * se
    ci_lo = delta - hw
    ci_hi = delta + hw

    pooled_var = (((na - 1) * va) + ((nb - 1) * vb)) / (na + nb - 2) if (na + nb) > 2 else 0.0
    hedges_g = None
    if pooled_var > 0.0:
        d = delta / math.sqrt(pooled_var)
        j_corr = 1.0 - (3.0 / (4.0 * (na + nb - 2) - 1.0)) if (na + nb - 2) > 1 else 1.0
        hedges_g = round(d * j_corr, 3)

    equiv = None
    if equiv_margin is not None:
        m = abs(float(equiv_margin))
        equiv = (ci_lo >= -m) and (ci_hi <= m)

    return {
        "delta": round(delta, 4),
        "ci_lo": round(ci_lo, 4),
        "ci_hi": round(ci_hi, 4),
        "half_width": round(hw, 4),
        "hedges_g": hedges_g,
        "equivalent": equiv,
        "equiv_test": "tost_alpha_0.025_via_95pct_ci" if equiv_margin is not None else None,
    }


def _load_stats_for_job(
    job_id: str,
    *,
    archive_root: Path | None,
    stats_dir: Path | None,
    hpc_bin: str,
) -> dict[str, Any] | None:
    if stats_dir is not None:
        cached = stats_dir / f"stats_{job_id}.json"
        if cached.is_file():
            return json.loads(cached.read_text(encoding="utf-8"))
    if archive_root is not None:
        proc = subprocess.run(
            [
                hpc_bin,
                "stats",
                "--archive-root",
                str(archive_root),
                "--job-id",
                str(job_id),
                "--summary",
                "--by-phase",
                "--format",
                "json",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            return json.loads(proc.stdout)
    return None


def _load_report_inclusions(
    *,
    archive_root: Path | None,
    report_html: Path | None,
    blackout_job_ids: Sequence[str],
    healthy_ref_job_id: str | None,
    hpc_bin: str,
) -> dict[str, dict[str, Any]]:
    """Loads `run_inclusions` from an exported `report.html` (or runs `diff --jobs --html`)."""
    inclusions: dict[str, dict[str, Any]] = {}
    cand_html = report_html
    if cand_html is None and archive_root is not None:
        default_html = archive_root / "report.html"
        if default_html.is_file():
            cand_html = default_html
    if cand_html is not None and cand_html.is_file():
        inclusions.update(eval_baselines.extract_report_inclusions(cand_html))

    # If any blackout job is missing from report.html and an archive + healthy reference job exist,
    # run `hpc-compose diff --jobs <healthy>,<degraded> --archive-root <archive> --html <tmp>` to observe
    # the real comparison inclusion gate directly.
    if archive_root is not None and healthy_ref_job_id is not None:
        missing = [jid for jid in blackout_job_ids if jid and jid not in inclusions and jid != healthy_ref_job_id]
        if missing:
            with tempfile.TemporaryDirectory(prefix="benchmark-diff-gate-") as tmp:
                html_out = Path(tmp) / "gate_report.html"
                job_list = ",".join([healthy_ref_job_id, *missing])
                proc = subprocess.run(
                    [
                        hpc_bin,
                        "diff",
                        "--jobs",
                        job_list,
                        "--archive-root",
                        str(archive_root),
                        "--html",
                        str(html_out),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if proc.returncode == 0 and html_out.is_file():
                    inclusions.update(eval_baselines.extract_report_inclusions(html_out))
    return inclusions


def _scenario_of(trial: dict[str, Any]) -> str:
    return str(trial.get("scenario") or "")


def analyze_perturbation_and_fidelity(
    trials: Sequence[dict[str, Any]],
    *,
    stats_by_job: dict[str, dict[str, Any]],
    truth_dir: Path | None,
    equiv_margin_pct: float = 5.0,
) -> dict[str, Any]:
    """Computes Table 1 rows: observer perturbation, energy fidelity, cadence, and controller RPCs."""
    pert = [t for t in trials if _scenario_of(t) == "perturbation"]
    fid = [t for t in trials if _scenario_of(t) == "fidelity"]

    p99_by_arm: dict[str, list[float]] = defaultdict(list)
    step_rpcs_by_arm: dict[str, list[float]] = defaultdict(list)
    net_rpcs_by_arm: dict[str, list[float]] = defaultdict(list)
    cadence_by_arm: dict[str, list[float]] = defaultdict(list)
    sdiag_resets_skipped = 0

    for t in pert:
        arm = str(t["arm"])
        p99 = t.get("latency_p99_ms")
        if p99 is None and truth_dir is not None and t.get("truth_subdir"):
            sub = truth_dir / str(t["truth_subdir"])
            for cand in (sub / "results" / "latency_summary.json", sub / "latency_summary.json"):
                if cand.is_file():
                    p99 = json.loads(cand.read_text(encoding="utf-8")).get("latency_p99_ms")
                    break
        if p99 is not None:
            p99_by_arm[arm].append(float(p99))

        sdiag = t.get("sdiag_delta")
        if sdiag is None and truth_dir is not None and t.get("truth_subdir"):
            sd_file = truth_dir / str(t["truth_subdir"]) / "sdiag_delta.json"
            if sd_file.is_file():
                sdiag = json.loads(sd_file.read_text(encoding="utf-8"))
        if isinstance(sdiag, dict):
            if sdiag.get("counter_reset_detected"):
                sdiag_resets_skipped += 1
            else:
                step_delta = sdiag.get("sampler_step_rpcs_delta")
                if step_delta is None and (
                    sdiag.get("step_info_delta") is not None or sdiag.get("step_create_delta") is not None
                ):
                    step_delta = float(sdiag.get("step_info_delta") or 0) + float(sdiag.get("step_create_delta") or 0)
                if step_delta is not None:
                    step_rpcs_by_arm[arm].append(float(step_delta))
                net_delta = sdiag.get("net_rpc_count_delta")
                if net_delta is None:
                    net_delta = sdiag.get("total_rpc_count_delta")
                if net_delta is not None:
                    net_rpcs_by_arm[arm].append(float(net_delta))

        if t.get("measured_interval_mean_s") is not None:
            cadence_by_arm[arm].append(float(t["measured_interval_mean_s"]))

    off_p99 = p99_by_arm.get("off", [])
    off_mean = (sum(off_p99) / len(off_p99)) if off_p99 else None

    fidelity_err: dict[tuple[str, str], list[float]] = defaultdict(list)
    for t in fid:
        iv = f"{t['interval_s']}s"
        mode = str(t.get("load_mode") or "steady")
        if t.get("measured_interval_mean_s") is not None:
            cadence_by_arm[iv].append(float(t["measured_interval_mean_s"]))
        err_pct = t.get("energy_err_pct")
        if err_pct is None:
            job_id = str(t.get("job_id") or "")
            stats = stats_by_job.get(job_id)
            hpc_j = (stats or {}).get("summary", {}).get("gpu_energy_joules")
            nvml_j = t.get("nvml_energy_j")
            if nvml_j is None and truth_dir is not None and t.get("truth_subdir"):
                nvml_file = truth_dir / str(t["truth_subdir"]) / "nvml_ref.jsonl"
                if nvml_file.is_file():
                    nvml_j = eval_baselines.nvml_ref_summary(
                        nvml_file,
                        start_s=t.get("gpu_window_start_s"),
                        end_s=t.get("gpu_window_end_s"),
                    ).get("energy_j")
            if hpc_j is not None and nvml_j is not None and float(nvml_j) > 0.0:
                err_pct = 100.0 * (float(hpc_j) - float(nvml_j)) / float(nvml_j)
        if err_pct is not None:
            fidelity_err[(iv, mode)].append(float(err_pct))

    arm_order = [
        a
        for a in ("off", "manual_loop", "30s", "5s", "2s", "1s")
        if a in p99_by_arm or any(k[0] == a for k in fidelity_err)
    ]
    rows: list[dict[str, Any]] = []
    for arm in arm_order:
        p99_vals = p99_by_arm.get(arm, [])
        if arm == "off":
            p99_delta_pct = {
                "delta": 0.0,
                "ci_lo": 0.0,
                "ci_hi": 0.0,
                "half_width": 0.0,
                "hedges_g": 0.0,
                "equivalent": True,
                "equiv_test": "baseline_reference",
            }
        elif off_mean and off_mean > 0.0 and p99_vals:
            # Normalize by the `off` baseline mean; absolute Welch CI (ms) is also preserved below.
            rel_treat = [100.0 * (v - off_mean) / off_mean for v in p99_vals]
            rel_base = [100.0 * (v - off_mean) / off_mean for v in off_p99]
            p99_delta_pct = welch_diff_ci95(rel_treat, rel_base, equiv_margin=equiv_margin_pct)
        else:
            p99_delta_pct = {"delta": None, "ci_lo": None, "ci_hi": None, "half_width": None, "equivalent": None}

        p99_delta_ms = (
            welch_diff_ci95(p99_vals, off_p99) if (arm != "off" and p99_vals and off_p99) else None
        )
        rows.append(
            {
                "arm": arm,
                "n_perturbation": len(p99_vals),
                "p99_ms": mean_ci95(p99_vals),
                "p99_delta_ms": p99_delta_ms,
                "p99_delta_pct": p99_delta_pct,
                "steady_err_pct": mean_ci95(fidelity_err.get((arm, "steady"), [])),
                "bursty_err_pct": mean_ci95(fidelity_err.get((arm, "bursty"), [])),
                "measured_interval_s": mean_ci95(cadence_by_arm.get(arm, [])),
                "sampler_step_rpcs": mean_ci95(step_rpcs_by_arm.get(arm, [])),
                "net_total_rpcs": mean_ci95(net_rpcs_by_arm.get(arm, [])),
            }
        )
    return {
        "equiv_margin_pct": equiv_margin_pct,
        "equiv_test": "tost_alpha_0.025_via_95pct_ci",
        "sdiag_resets_skipped": sdiag_resets_skipped,
        "rows": rows,
    }


def analyze_blackout_and_integrity(
    trials: Sequence[dict[str, Any]],
    *,
    stats_by_job: dict[str, dict[str, Any]],
    truth_dir: Path | None = None,
    report_inclusions: dict[str, dict[str, Any]] | None = None,
    canary_audit: dict[str, Any] | None = None,
    lifecycle_rows: Sequence[dict[str, Any]] = (),
    energy_tolerance_j: float | None = None,
    sampler_timeout_s: float = 2.0,
) -> dict[str, Any]:
    """Computes Table 2: Group A (fault-time validity), Group B (lifecycle), Group C (integrity)."""
    inclusions = report_inclusions or {}
    group_a: list[dict[str, Any]] = []
    blackout_trials = [t for t in trials if _scenario_of(t) == "blackout"]
    by_gap: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for t in blackout_trials:
        by_gap[int(t.get("inject_blackout_s") or 0)].append(t)

    for gap_s in sorted(by_gap):
        gap_trials = by_gap[gap_s]
        scores_naive: list[dict[str, Any]] = []
        scores_gap: list[dict[str, Any]] = []
        scores_hpc: list[dict[str, Any]] = []
        skipped_count = 0
        for t in gap_trials:
            job_id = str(t.get("job_id") or "")
            stats = stats_by_job.get(job_id) or {}
            summary = stats.get("summary") or {}
            truth_j = t.get("truth_energy_j")
            manual_naive = t.get("manual_naive")
            manual_gap = t.get("manual_gap_aware")
            if truth_dir is not None and t.get("truth_subdir"):
                t_truth_dir = truth_dir / str(t["truth_subdir"])
                if truth_j is None:
                    nvml_sum_path = t_truth_dir / "nvml_truth_summary.json"
                    if nvml_sum_path.is_file():
                        try:
                            truth_j = json.loads(nvml_sum_path.read_text(encoding="utf-8")).get("energy_j")
                        except (OSError, json.JSONDecodeError):
                            pass
                if (manual_naive is None or manual_gap is None) and (t_truth_dir / "manual_baselines.json").is_file():
                    try:
                        mb = json.loads((t_truth_dir / "manual_baselines.json").read_text(encoding="utf-8"))
                        manual_naive = manual_naive if isinstance(manual_naive, dict) else mb.get("naive")
                        manual_gap = manual_gap if isinstance(manual_gap, dict) else mb.get("gap_aware")
                    except (OSError, json.JSONDecodeError):
                        pass
            if truth_j is None:
                skipped_count += 1
                continue
            hpc_iv = float(t.get("interval_s") or 5.0)
            manual_iv = float(t.get("manual_expected_interval_s") or 1.0)
            inc = inclusions.get(job_id)
            excluded_by_pipeline = (not bool(inc.get("included_by_default"))) if isinstance(inc, dict) else None
            hpc_rep = {
                "energy_j": summary.get("gpu_energy_joules"),
                "observed_s": summary.get("observed_seconds"),
                "uncovered_s": summary.get("uncovered_seconds"),
                "coverage_ratio": summary.get("coverage_ratio"),
            }
            scores_hpc.append(
                eval_baselines.score_validity_rule(
                    truth_energy_j=float(truth_j),
                    reported=hpc_rep,
                    injected_gap_s=float(gap_s),
                    expected_interval_s=hpc_iv,
                    energy_tolerance_j=energy_tolerance_j,
                    sampler_timeout_s=sampler_timeout_s,
                    excluded_by_pipeline=excluded_by_pipeline,
                )
            )
            if isinstance(manual_naive, dict):
                scores_naive.append(
                    eval_baselines.score_validity_rule(
                        truth_energy_j=float(truth_j),
                        reported=manual_naive,
                        injected_gap_s=float(gap_s),
                        expected_interval_s=manual_iv,
                        energy_tolerance_j=energy_tolerance_j,
                        sampler_timeout_s=sampler_timeout_s,
                        excluded_by_pipeline=False,
                    )
                )
            if isinstance(manual_gap, dict):
                scores_gap.append(
                    eval_baselines.score_validity_rule(
                        truth_energy_j=float(truth_j),
                        reported=manual_gap,
                        injected_gap_s=float(gap_s),
                        expected_interval_s=manual_iv,
                        energy_tolerance_j=energy_tolerance_j,
                        sampler_timeout_s=sampler_timeout_s,
                        excluded_by_pipeline=False,
                    )
                )
        row_a: dict[str, Any] = {
            "scenario": f"RTX 4090 {gap_s}s load-transition blackout",
            "tier": "replay, real RTX 4090",
            "n": len(scores_hpc),
            "naive": _method_rates(scores_naive),
            "gap_aware": _method_rates(scores_gap),
            "hpc_compose": _method_rates(scores_hpc),
            "gate_observed_count": sum(1 for s in scores_hpc if s.get("gate_observed")),
        }
        if skipped_count:
            row_a["skipped_count"] = skipped_count
        group_a.append(row_a)

    group_b = list(lifecycle_rows)

    group_c: list[dict[str, Any]] = []
    if canary_audit is not None:
        group_c.append(
            {
                "check": "1-byte bundle tamper",
                "result": "rejected" if canary_audit.get("one_byte_tamper_rejected") else "FAILED",
            }
        )
        group_c.append(
            {
                "check": "Single-field spec drift (`slurm.time`)",
                "result": "detected" if canary_audit.get("single_field_spec_drift_detected") else "FAILED",
            }
        )
        group_c.append(
            {
                "check": "RO-Crate 0.5 JSON-LD + SHA256SUMS",
                "result": "valid" if canary_audit.get("ro_crate_valid") else "FAILED",
            }
        )
        det = canary_audit.get("in_policy_detected", 0)
        inj = canary_audit.get("in_policy_injected", 0)
        bounds = canary_audit.get("documented_boundaries") or {}
        b_ok = int(bool(bounds.get("short_env_value_lt8_preserved"))) + int(
            bool(bounds.get("opt_in_include_artifacts_preserved"))
        )
        group_c.append(
            {
                "check": "Redaction canaries (in-policy / boundaries)",
                "result": f"{det}/{inj} caught; {b_ok}/2 documented boundaries verified",
            }
        )

    return {"group_a": group_a, "group_b": group_b, "group_c": group_c}


def _rate(scores: Sequence[dict[str, Any]], key: str) -> str:
    if not scores:
        return "—"
    return f"{sum(1 for s in scores if s.get(key))}/{len(scores)}"


def _method_rates(scores: Sequence[dict[str, Any]]) -> dict[str, str]:
    return {
        "all_passed": _rate(scores, "all_passed"),
        "bound_sound": _rate(scores, "bound_sound"),
        "disclosure_accurate": _rate(scores, "disclosure_accurate"),
        "gated_excluded": _rate(scores, "gated_excluded"),
    }


def analyze_phase_eval(
    trials: Sequence[dict[str, Any]],
    *,
    stats_by_job: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Computes phase-attributed GPU time, J/sample, and CI-verified whole-vs-eval ranking inversion."""
    pe = [t for t in trials if _scenario_of(t) == "phase-eval"]
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for t in pe:
        tier = str(t.get("duration_tier") or "short")
        mode = str(t.get("serving_mode") or "cuda_graph")
        grouped[(tier, mode)].append(t)

    raw_whole: dict[tuple[str, str], list[float]] = {}
    raw_eval: dict[tuple[str, str], list[float]] = {}
    cells: list[dict[str, Any]] = []

    for tier in ("short", "long"):
        for mode in ("cuda_graph", "enforce_eager"):
            cell_trials = grouped.get((tier, mode), [])
            if not cell_trials:
                continue
            phase_buckets: dict[str, list[float]] = defaultdict(list)
            total_s_vals: list[float] = []
            total_wh_vals: list[float] = []
            whole_j_per_sample: list[float] = []
            eval_j_per_sample: list[float] = []

            for t in cell_trials:
                job_id = str(t.get("job_id") or "")
                stats = stats_by_job.get(job_id) or {}
                summary = stats.get("summary") or {}
                phases_report = stats.get("phases") or {}
                phase_rows = phases_report.get("phases") or []
                limit = float((t.get("env") or {}).get("LM_EVAL_LIMIT") or t.get("eval_samples") or 64)

                model_load_s = 0.0
                warmup_s = 0.0
                eval_active_s = 0.0
                eval_undecl_idle_s = 0.0
                teardown_s = 0.0
                unattr_s = 0.0
                eval_j = 0.0

                for row in phase_rows:
                    pname = str(row.get("name") or "")
                    dur = float(row.get("duration_seconds") or 0.0)
                    undecl = float(row.get("undeclared_idle_gpu_seconds") or 0.0)
                    if pname == "model_load":
                        model_load_s += dur
                    elif pname == "warmup":
                        warmup_s += dur
                    elif pname == "eval":
                        eval_undecl_idle_s += min(dur, undecl)
                        eval_active_s += max(0.0, dur - min(dur, undecl))
                        eval_j += float(row.get("gpu_energy_joules") or 0.0)
                    elif pname == "teardown":
                        teardown_s += dur
                    elif pname == "(unattributed)":
                        unattr_s += dur

                wall_s = float(
                    summary.get("wall_seconds")
                    or (model_load_s + warmup_s + eval_active_s + eval_undecl_idle_s + teardown_s + unattr_s)
                )
                total_j = float(summary.get("gpu_energy_joules") or 0.0)
                total_wh = float(summary.get("gpu_energy_wh") or (total_j / 3600.0))

                phase_buckets["model_load"].append(model_load_s)
                phase_buckets["warmup"].append(warmup_s)
                phase_buckets["eval_active"].append(eval_active_s)
                phase_buckets["eval_undeclared_idle"].append(eval_undecl_idle_s)
                phase_buckets["teardown"].append(teardown_s)
                phase_buckets["unattributed"].append(unattr_s)
                total_s_vals.append(wall_s)
                total_wh_vals.append(total_wh)
                if limit > 0.0 and total_j > 0.0:
                    whole_j_per_sample.append(total_j / limit)
                if limit > 0.0 and eval_j > 0.0:
                    eval_j_per_sample.append(eval_j / limit)

            raw_whole[(tier, mode)] = whole_j_per_sample
            raw_eval[(tier, mode)] = eval_j_per_sample
            cells.append(
                {
                    "duration_tier": tier,
                    "serving_mode": mode,
                    "label": "CUDA-graph" if mode == "cuda_graph" else "Eager",
                    "n": len(cell_trials),
                    "phases_s": {k: mean_ci95(v) for k, v in phase_buckets.items()},
                    "total_wall_s": mean_ci95(total_s_vals),
                    "total_gpu_wh": mean_ci95(total_wh_vals),
                    "whole_job_j_per_sample": mean_ci95(whole_j_per_sample),
                    "eval_only_j_per_sample": mean_ci95(eval_j_per_sample),
                }
            )

    def _contrast(tier: str, store: dict[tuple[str, str], list[float]]) -> dict[str, Any]:
        cg = store.get((tier, "cuda_graph"), [])
        eg = store.get((tier, "enforce_eager"), [])
        if not cg or not eg:
            return {"diff": None, "ci_winner": None, "point_winner": None}
        diff = welch_diff_ci95(cg, eg)  # cuda_graph - enforce_eager (negative => cuda_graph lower energy => wins)
        cg_mean = sum(cg) / len(cg)
        eg_mean = sum(eg) / len(eg)
        if cg_mean < eg_mean:
            point_winner = "cuda_graph"
        elif eg_mean < cg_mean:
            point_winner = "enforce_eager"
        else:
            point_winner = "tie"
        ci_lo = diff.get("ci_lo")
        ci_hi = diff.get("ci_hi")
        if ci_lo is not None and ci_hi is not None:
            if ci_hi < 0.0:
                ci_winner = "cuda_graph"
            elif ci_lo > 0.0:
                ci_winner = "enforce_eager"
            else:
                ci_winner = "inconclusive"
        else:
            ci_winner = "inconclusive"
        return {"diff": diff, "ci_winner": ci_winner, "point_winner": point_winner}

    short_whole = _contrast("short", raw_whole)
    short_eval = _contrast("short", raw_eval)
    long_whole = _contrast("long", raw_whole)
    long_eval = _contrast("long", raw_eval)

    def _inverted(whole_c: dict[str, Any], eval_c: dict[str, Any]) -> bool:
        ww, ew = whole_c.get("ci_winner"), eval_c.get("ci_winner")
        return ww in ("cuda_graph", "enforce_eager") and ew in ("cuda_graph", "enforce_eager") and ww != ew

    return {
        "cells": cells,
        "rankings": {
            "definition": "within_tier_whole_job_vs_eval_only_welch_ci95_excludes_zero",
            "short_whole_job": short_whole,
            "short_eval_only": short_eval,
            "long_whole_job": long_whole,
            "long_eval_only": long_eval,
            "short_ranking_inverted": _inverted(short_whole, short_eval),
            "long_ranking_inverted": _inverted(long_whole, long_eval),
        },
    }


def _fmt_mean_ci(stat: dict[str, Any], *, decimals: int = 1, suffix: str = "") -> str:
    if stat.get("mean") is None:
        return "—"
    m = f"{float(stat['mean']):.{decimals}f}"
    kind = stat.get("interval_kind")
    if kind == "observed_range":
        lo = f"{float(stat['ci_lo']):.{decimals}f}"
        hi = f"{float(stat['ci_hi']):.{decimals}f}"
        return f"{m} [{lo}..{hi}]{suffix}"
    hw = stat.get("half_width")
    if kind == "t_ci95" and hw is not None:
        return f"{m} ± {float(hw):.{decimals}f}{suffix}"
    return f"{m}{suffix}"


def render_table1_markdown(t1: dict[str, Any]) -> str:
    lines = [
        "| Arm | p99 Δ (%) (95% CI) | Steady Err (%) | Bursty Err (%) | Step RPCs |",
        "| :--- | :---: | :---: | :---: | :---: |",
    ]
    for r in t1["rows"]:
        d = r["p99_delta_pct"]
        if d.get("delta") is not None and d.get("half_width") is not None:
            p99_str = f"{d['delta']:+.1f} ± {d['half_width']:.1f}"
        elif d.get("delta") is not None:
            p99_str = f"{d['delta']:+.1f}"
        else:
            p99_str = "—"
        lines.append(
            f"| `{r['arm']}` | {p99_str} | {_fmt_mean_ci(r['steady_err_pct'])} | "
            f"{_fmt_mean_ci(r['bursty_err_pct'])} | {_fmt_mean_ci(r['sampler_step_rpcs'], decimals=0)} |"
        )
    return "\n".join(lines) + "\n"


def render_table1_latex(t1: dict[str, Any]) -> str:
    lines = [
        r"\begin{tabular}{@{}lrrrr@{}}",
        r"\toprule",
        r"Arm & p99 $\Delta$ (\%) & Steady (\%) & Bursty (\%) & Step RPCs \\",
        r"\midrule",
    ]
    for r in t1["rows"]:
        d = r["p99_delta_pct"]
        if d.get("delta") is not None and d.get("half_width") is not None:
            p99_str = f"${d['delta']:+.1f} \\pm {d['half_width']:.1f}$"
        elif d.get("delta") is not None:
            p99_str = f"${d['delta']:+.1f}$"
        else:
            p99_str = "---"
        st = _fmt_mean_ci(r["steady_err_pct"]).replace("±", r"$\pm$").replace("—", "---")
        bu = _fmt_mean_ci(r["bursty_err_pct"]).replace("±", r"$\pm$").replace("—", "---")
        rp = _fmt_mean_ci(r["sampler_step_rpcs"], decimals=0).replace("±", r"$\pm$").replace("—", "---")
        arm_tex = str(r["arm"]).replace("_", r"\_")
        lines.append(f"\\texttt{{{arm_tex}}} & {p99_str} & {st} & {bu} & {rp} \\\\")
    lines.extend([r"\bottomrule", r"\end{tabular}"])
    return "\n".join(lines) + "\n"


def _fmt_triplet(rates: dict[str, str]) -> str:
    return f"{rates['bound_sound']} / {rates['disclosure_accurate']} / {rates['gated_excluded']}"


def render_table2_markdown(t2: dict[str, Any]) -> str:
    lines = [
        "### Group A — Fault-Time Measurement Validity (Bound / Disclosure / Pipeline-Gated)",
        "",
        "| Scenario | Tier | n | Naive (B/D/G) | Gap-Aware (B/D/G) | `hpc-compose` (B/D/G) |",
        "| :--- | :--- | :---: | :---: | :---: | :---: |",
    ]
    for r in t2["group_a"]:
        lines.append(
            f"| {r['scenario']} | {r['tier']} | {r['n']} | {_fmt_triplet(r['naive'])} | "
            f"{_fmt_triplet(r['gap_aware'])} | {_fmt_triplet(r['hpc_compose'])} |"
        )
    if t2["group_b"]:
        lines.extend(["", "### Group B — Lifecycle & Multi-Node Verification", "", "| Scenario | Tier | Result |", "| :--- | :--- | :--- |"])
        for b in t2["group_b"]:
            lines.append(f"| {b.get('scenario', '')} | {b.get('tier', '')} | {b.get('result', '')} |")
    if t2["group_c"]:
        lines.extend(["", "### Group C — Provenance & Redaction Verification", "", "| Verification Check | Result |", "| :--- | :--- |"])
        for c in t2["group_c"]:
            lines.append(f"| {c['check']} | {c['result']} |")
    return "\n".join(lines) + "\n"


def _tex_escape(text: str) -> str:
    return (
        text.replace("\\", r"\textbackslash{}")
        .replace("{", r"\{")
        .replace("}", r"\}")
        .replace("_", r"\_")
        .replace("%", r"\%")
        .replace("&", r"\&")
        .replace("#", r"\#")
        .replace("$", r"\$")
        .replace("^", r"\textasciicircum{}")
        .replace("~", r"\textasciitilde{}")
        .replace("`", "")
        .replace("—", "---")
    )


def render_table2_latex(t2: dict[str, Any]) -> str:
    lines = [
        r"\begin{tabular}{@{}llcccc@{}}",
        r"\toprule",
        r"Scenario / Check & Tier & $n$ & Naive (B/D/G) & Gap-Aware (B/D/G) & \texttt{hpc-compose} (B/D/G) \\",
        r"\midrule",
    ]
    for r in t2["group_a"]:
        lines.append(
            f"{_tex_escape(r['scenario'])} & {_tex_escape(r['tier'])} & {r['n']} & "
            f"{_tex_escape(_fmt_triplet(r['naive']))} & {_tex_escape(_fmt_triplet(r['gap_aware']))} & "
            f"{_tex_escape(_fmt_triplet(r['hpc_compose']))} \\\\"
        )
    if t2["group_b"]:
        lines.append(r"\midrule")
        for b in t2["group_b"]:
            lines.append(
                f"{_tex_escape(str(b.get('scenario', '')))} & {_tex_escape(str(b.get('tier', '')))} & "
                f"\\multicolumn{{4}}{{l}}{{{_tex_escape(str(b.get('result', '')))}}} \\\\"
            )
    if t2["group_c"]:
        lines.append(r"\midrule")
        for c in t2["group_c"]:
            lines.append(
                f"{_tex_escape(c['check'])} & audit & \\multicolumn{{4}}{{l}}{{{_tex_escape(c['result'])}}} \\\\"
            )
    lines.extend([r"\bottomrule", r"\end{tabular}"])
    return "\n".join(lines) + "\n"


def render_paper_macros(t1: dict[str, Any], t2: dict[str, Any], pe: dict[str, Any]) -> str:
    """Emits deterministic LaTeX macros for direct `\\input{generated/paper_macros.tex}`."""
    lines = ["% Auto-generated by scripts/benchmark/analyze_campaign.py — do not hand-edit."]
    lines.append(f"\\newcommand{{\\perturbationEquivMarginPct}}{{{t1['equiv_margin_pct']:.1f}}}")
    rankings = pe.get("rankings") or {}
    lines.append(
        f"\\newcommand{{\\shortTierRankingInverted}}{{{'true' if rankings.get('short_ranking_inverted') else 'false'}}}"
    )
    lines.append(
        f"\\newcommand{{\\longTierRankingInverted}}{{{'true' if rankings.get('long_ranking_inverted') else 'false'}}}"
    )
    for cell in pe.get("cells") or []:
        prefix = f"phaseEval{cell['duration_tier'].capitalize()}{''.join(p.capitalize() for p in cell['serving_mode'].split('_'))}"
        wj = cell["whole_job_j_per_sample"].get("mean")
        ej = cell["eval_only_j_per_sample"].get("mean")
        ml = cell["phases_s"]["model_load"].get("mean")
        if wj is not None:
            lines.append(f"\\newcommand{{\\{prefix}WholeJPerSample}}{{{wj:.1f}}}")
        if ej is not None:
            lines.append(f"\\newcommand{{\\{prefix}EvalJPerSample}}{{{ej:.1f}}}")
        if ml is not None:
            lines.append(f"\\newcommand{{\\{prefix}ModelLoadS}}{{{ml:.1f}}}")
    return "\n".join(lines) + "\n"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Analyze exported benchmark campaign archives into paper tables & phase chart data")
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--archive-root", type=Path, default=None)
    parser.add_argument("--report-html", type=Path, default=None)
    parser.add_argument("--stats-dir", type=Path, default=None)
    parser.add_argument("--truth-dir", type=Path, default=None)
    parser.add_argument("--canary-audit-json", type=Path, default=None)
    parser.add_argument("--lifecycle-json", type=Path, default=None)
    parser.add_argument("--hpc-compose-bin", default="hpc-compose")
    parser.add_argument("--equiv-margin-pct", type=float, default=5.0)
    parser.add_argument("--energy-tolerance-j", type=float, default=None)
    parser.add_argument("--out-dir", type=Path, required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    trials = manifest.get("trials") or []

    stats_by_job: dict[str, dict[str, Any]] = {}
    for t in trials:
        job_id = t.get("job_id")
        if not job_id:
            continue
        st = _load_stats_for_job(
            str(job_id),
            archive_root=args.archive_root,
            stats_dir=args.stats_dir,
            hpc_bin=args.hpc_compose_bin,
        )
        if st is not None:
            stats_by_job[str(job_id)] = st

    blackout_ids = [str(t["job_id"]) for t in trials if _scenario_of(t) == "blackout" and t.get("job_id")]
    healthy_ref = next(
        (str(t["job_id"]) for t in trials if _scenario_of(t) != "blackout" and t.get("job_id")),
        None,
    )
    inclusions = _load_report_inclusions(
        archive_root=args.archive_root,
        report_html=args.report_html,
        blackout_job_ids=blackout_ids,
        healthy_ref_job_id=healthy_ref,
        hpc_bin=args.hpc_compose_bin,
    )

    canary = (
        json.loads(args.canary_audit_json.read_text(encoding="utf-8"))
        if args.canary_audit_json is not None and args.canary_audit_json.is_file()
        else None
    )
    lifecycle_rows = (
        json.loads(args.lifecycle_json.read_text(encoding="utf-8"))
        if args.lifecycle_json is not None and args.lifecycle_json.is_file()
        else []
    )

    t1 = analyze_perturbation_and_fidelity(
        trials,
        stats_by_job=stats_by_job,
        truth_dir=args.truth_dir,
        equiv_margin_pct=args.equiv_margin_pct,
    )
    t2 = analyze_blackout_and_integrity(
        trials,
        stats_by_job=stats_by_job,
        truth_dir=args.truth_dir,
        report_inclusions=inclusions,
        canary_audit=canary,
        lifecycle_rows=lifecycle_rows,
        energy_tolerance_j=args.energy_tolerance_j,
    )
    pe = analyze_phase_eval(trials, stats_by_job=stats_by_job)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / "table1.json").write_text(json.dumps(t1, indent=2) + "\n", encoding="utf-8")
    (args.out_dir / "table1.md").write_text(render_table1_markdown(t1), encoding="utf-8")
    (args.out_dir / "table1.tex").write_text(render_table1_latex(t1), encoding="utf-8")
    (args.out_dir / "table2.json").write_text(json.dumps(t2, indent=2) + "\n", encoding="utf-8")
    (args.out_dir / "table2.md").write_text(render_table2_markdown(t2), encoding="utf-8")
    (args.out_dir / "table2.tex").write_text(render_table2_latex(t2), encoding="utf-8")
    (args.out_dir / "phase_breakdown_data.json").write_text(json.dumps(pe, indent=2) + "\n", encoding="utf-8")
    (args.out_dir / "paper_macros.tex").write_text(render_paper_macros(t1, t2, pe), encoding="utf-8")
    print(f"Wrote Table 1, Table 2 (md+tex), phase_breakdown_data.json, and paper_macros.tex to {args.out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
