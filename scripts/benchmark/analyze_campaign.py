#!/usr/bin/env python3
"""Deterministic statistical analysis & paper-table/macro generator for hpc-compose benchmarks.

Pure Python 3.11+ stdlib only. Consumes:
  - `campaign_manifest.json` produced by `run_campaign.py`
  - Exported `--archive-root` bundle (invoking `hpc-compose stats --summary --by-phase --format json`
    and reading `report.html` `run_inclusions` for real comparison-gate verification) OR pre-extracted
    `--stats-dir` + optional `--report-html`
  - Sealed out-of-band `truth/` directory (`nvml_ref.jsonl`, `manual.csv`, `results/latency_summary.json`, ...)
  - Optional `canary_audit.json` from `verify_integrity.py canary-audit`
  - Optional `lifecycle_rows.json` (structured per-rep JSON or legacy list) for dev-cluster drill validation & macros

Emits:
  - `table1.json`, `table1.md`, `table1.tex` (perturbation, fidelity with manual_loop & sampling adequacy warnings, cadence, controller RPCs)
  - `table2.json`, `table2.md`, `table2.tex` (bare-metal RTX 4090 undersampling & fault validity, portability startup-vs-eval, provenance/redaction audits)
  - `phase_breakdown_data.json` (input to `plot_phase_breakdown.py`, plus implied & measured break-even data)
  - `paper_macros.tex` (`\\newcommand` values for direct `\\input{}` into `paper/main.tex`)
"""

from __future__ import annotations

import argparse
import datetime as dt
import itertools
import json
import math
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_baselines  # noqa: E402  # standalone scripts directory added to sys.path above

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
    for lo, hi in itertools.pairwise(keys):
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


def extract_report_payload(report_html_path: Path | str) -> dict[str, Any]:
    """Extracts the full embedded `hpc-report-data` JSON payload from an `hpc-compose` HTML report."""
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


def _load_stats_text_for_job(
    job_id: str,
    *,
    archive_root: Path | None,
    hpc_bin: str,
    cache: dict[str, str] | None = None,
) -> str:
    if cache is not None and job_id in cache:
        return cache[job_id]
    if archive_root is None:
        return ""
    proc = subprocess.run(
        [
            hpc_bin,
            "stats",
            "--archive-root",
            str(archive_root),
            "--job-id",
            str(job_id),
            "--summary",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    out = (proc.stdout or "") + "\n" + (proc.stderr or "") if proc.returncode == 0 else ""
    if cache is not None:
        cache[job_id] = out
    return out


def _count_gpu_util_reversals(gpu_jsonl_path: Path) -> tuple[int, int, float]:
    """Counts sharp GPU utilization reversals (>= 20 pp direction flips), matching `assess_sampling_adequacy`."""
    if not gpu_jsonl_path.is_file():
        return 0, 0, 0.0
    utils: list[float] = []
    for line in gpu_jsonl_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        if row.get("device_kind") == "mig":
            continue
        raw_u = row.get("utilization_gpu")
        if raw_u is None:
            continue
        try:
            val = float(raw_u)
        except (TypeError, ValueError):
            continue
        if math.isfinite(val):
            utils.append(val)
    deltas = [b - a for a, b in itertools.pairwise(utils)]
    reversals = 0
    pairs = 0
    for d0, d1 in itertools.pairwise(deltas):
        pairs += 1
        if abs(d0) >= 20.0 and abs(d1) >= 20.0 and d0 * d1 < 0.0:
            reversals += 1
    rate = (reversals / pairs) if pairs > 0 else 0.0
    return reversals, pairs, rate


def _assess_job_sampling_adequacy(
    job_id: str,
    stats: dict[str, Any] | None,
    *,
    trial: dict[str, Any] | None = None,
    archive_root: Path | None = None,
    hpc_bin: str = "hpc-compose",
    text_cache: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Inspects sampling adequacy from `stats --format json`, text output, or clean fallback heuristics."""
    st = stats or {}
    summary = st.get("summary") or {}
    adequacy = st.get("sampling_adequacy")
    if not isinstance(adequacy, dict):
        adequacy = summary.get("sampling_adequacy")

    if isinstance(adequacy, dict):
        tier = str(adequacy.get("tier") or "").lower()
        warning = adequacy.get("warning")
        sample_count = adequacy.get("sample_count")
        interval_s = adequacy.get("interval_seconds")
        ratio = adequacy.get("interval_to_wall_ratio")
        reversals = int(adequacy.get("rapid_swing_reversals") or 0)
        rev_rate = float(adequacy.get("reversal_rate") or 0.0)
        explicit_too_few = adequacy.get("too_few_samples")
        explicit_rapid = adequacy.get("rapid_burst_aliasing")
        blocks_energy = bool(
            adequacy.get("blocks_energy_comparison")
            or adequacy.get("energy_comparison_blocked")
            or adequacy.get("energy_blocked")
        )
        warned = (
            tier in ("coarse", "insufficient")
            or bool(warning)
            or explicit_too_few is True
            or explicit_rapid is True
        )
        if not warned:
            return {
                "source": "stats_json",
                "binary_warned": False,
                "warned": False,
                "blocks_energy": blocks_energy,
                "kind": "good",
                "marker": "",
                "latex_marker": "",
                "sample_count": sample_count,
                "interval_s": interval_s,
                "warning": warning,
            }
        warn_low = str(warning or "").lower()
        is_low_sample = (
            explicit_too_few is True
            or (sample_count is not None and int(sample_count) <= 10)
            or (ratio is not None and float(ratio) >= 0.15)
            or ("only " in warn_low and "sample" in warn_low)
        )
        is_rapid_swing = (
            explicit_rapid is True
            or (reversals >= 6 and rev_rate >= 0.35)
            or any(tok in warn_low for tok in ("swung sharply", "reversal", "alias"))
        )
        if is_low_sample:
            kind, marker, latex_marker = "low_sample", "†", r"\dagger"
        elif is_rapid_swing:
            kind, marker, latex_marker = "rapid_swing", "‡", r"\ddagger"
        else:
            kind, marker, latex_marker = "low_sample", "†", r"\dagger"
        return {
            "source": "stats_json",
            "binary_warned": True,
            "warned": True,
            "blocks_energy": blocks_energy,
            "kind": kind,
            "marker": marker,
            "latex_marker": latex_marker,
            "sample_count": sample_count,
            "interval_s": interval_s,
            "warning": warning,
        }

    gpu_u = summary.get("gpu_util_pct") if isinstance(summary.get("gpu_util_pct"), dict) else {}
    cpu_u = summary.get("cpu_util_pct") if isinstance(summary.get("cpu_util_pct"), dict) else {}
    sample_count = gpu_u.get("sample_count") if gpu_u.get("sample_count") is not None else cpu_u.get("sample_count")
    interval_s = (st.get("sampler") or {}).get("interval_seconds")
    if interval_s is None and trial is not None:
        interval_s = trial.get("interval_s")
    wall_s = summary.get("wall_seconds")

    if archive_root is not None and job_id:
        text_out = _load_stats_text_for_job(
            job_id, archive_root=archive_root, hpc_bin=hpc_bin, cache=text_cache
        )
        low = text_out.lower()
        if "only " in low and "sample" in low and ("off by tens of percent" in low or "short bursts" in low):
            return {
                "source": "stats_text",
                "binary_warned": True,
                "warned": True,
                "blocks_energy": False,
                "kind": "low_sample",
                "marker": "†",
                "latex_marker": r"\dagger",
                "sample_count": sample_count,
                "interval_s": interval_s,
                "warning": "detected in stats text output",
            }
        if "swung sharply" in low or ("reversals across" in low and "alias" in low):
            return {
                "source": "stats_text",
                "binary_warned": True,
                "warned": True,
                "blocks_energy": False,
                "kind": "rapid_swing",
                "marker": "‡",
                "latex_marker": r"\ddagger",
                "sample_count": sample_count,
                "interval_s": interval_s,
                "warning": "detected in stats text output",
            }

    # Clean fallback for older binaries that predate `sampling_adequacy` in JSON/text output.
    ratio = (float(interval_s) / float(wall_s)) if (interval_s and wall_s and float(wall_s) > 0.0) else None
    if (
        (sample_count is not None and int(sample_count) <= 10)
        or (ratio is not None and ratio >= 0.15)
        or (sample_count is None and interval_s is not None and float(interval_s) >= 30.0)
    ):
        return {
            "source": "fallback",
            "binary_warned": False,
            "warned": True,
            "blocks_energy": False,
            "kind": "low_sample",
            "marker": "†",
            "latex_marker": r"\dagger",
            "sample_count": sample_count,
            "interval_s": interval_s,
            "warning": None,
        }
    if archive_root is not None and job_id and interval_s is not None and float(interval_s) > 1.0:
        gpu_jsonl = archive_root / ".hpc-compose" / str(job_id) / "metrics" / "gpu.jsonl"
        reversals, _pairs, rev_rate = _count_gpu_util_reversals(gpu_jsonl)
        if reversals >= 6 and rev_rate >= 0.35:
            return {
                "source": "fallback",
                "binary_warned": False,
                "warned": True,
                "blocks_energy": False,
                "kind": "rapid_swing",
                "marker": "‡",
                "latex_marker": r"\ddagger",
                "sample_count": sample_count,
                "interval_s": interval_s,
                "warning": None,
            }
    return {
        "source": "fallback",
        "binary_warned": False,
        "warned": False,
        "blocks_energy": False,
        "kind": "good",
        "marker": "",
        "latex_marker": "",
        "sample_count": sample_count,
        "interval_s": interval_s,
        "warning": None,
    }


def _load_undersampled_diff_models(
    *,
    archive_root: Path | None,
    report_html: Path | None,
    undersampled_job_ids: Sequence[str],
    healthy_ref_job_id: str | None,
    healthy_ref_by_job: dict[str, str] | None = None,
    hpc_bin: str,
) -> dict[str, dict[str, Any]]:
    """Runs `hpc-compose diff --archive-root ... --jobs <job_id>,<peer> --html <tmp>` per job.

    Pairing each undersampled trial individually against a same-workload healthy 5s peer
    ensures `slurm.metrics.interval` is the sole varying factor, isolating the undersampled
    job into its own single-run aggregate so its energy-comparison gate holds independently.
    """
    ids = [str(j) for j in undersampled_job_ids if j]
    ref_map = healthy_ref_by_job or {}
    models: dict[str, dict[str, Any]] = {}
    if archive_root is not None and ids and (healthy_ref_job_id or ref_map):
        with tempfile.TemporaryDirectory(prefix="benchmark-diff-undersampled-") as tmp:
            tmp_path = Path(tmp)
            for job_id in ids:
                peer_id = ref_map.get(job_id) or healthy_ref_job_id
                if not peer_id or job_id == peer_id:
                    continue
                html_out = tmp_path / f"undersampled_diff_{job_id}.html"
                proc = subprocess.run(
                    [
                        hpc_bin,
                        "diff",
                        "--archive-root",
                        str(archive_root),
                        "--jobs",
                        f"{job_id},{peer_id}",
                        "--html",
                        str(html_out),
                    ],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if proc.returncode == 0 and html_out.is_file():
                    payload = extract_report_payload(html_out)
                    model = payload.get("model")
                    models[job_id] = model if isinstance(model, dict) else payload
        if models:
            return models
    if report_html is not None and report_html.is_file():
        payload = extract_report_payload(report_html)
        model = payload.get("model")
        shared = model if isinstance(model, dict) else payload
        if shared:
            return {job_id: shared for job_id in ids}
    return {}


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


def _is_clean_undersampled_trial(trial: dict[str, Any]) -> bool:
    """Returns True for clean (non-blackout) metered trials with coarse >=30s sampling."""
    return (
        _scenario_of(trial) != "blackout"
        and trial.get("metrics_enabled", True) is not False
        and int(trial.get("interval_s") or 0) >= 30
    )


def _manual_fidelity_window_bounds(
    trial: dict[str, Any],
    sub: Path,
) -> tuple[float | None, float | None]:
    win_start = trial.get("gpu_window_start_s")
    win_end = trial.get("gpu_window_end_s")
    if win_start is not None and win_end is not None:
        return float(win_start), float(win_end)
    for fname in ("nvml_truth_summary.json", "manual_baselines.json"):
        cand = sub / fname
        if not cand.is_file():
            continue
        try:
            data = json.loads(cand.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        lo = data.get("window_start_s")
        hi = data.get("window_end_s")
        if lo is not None and hi is not None:
            return float(lo), float(hi)
    return None, None


def analyze_perturbation_and_fidelity(
    trials: Sequence[dict[str, Any]],
    *,
    stats_by_job: dict[str, dict[str, Any]],
    truth_dir: Path | None,
    equiv_margin_pct: float = 5.0,
    archive_root: Path | None = None,
    hpc_bin: str = "hpc-compose",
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
    fidelity_adequacy: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    manual_block_errs: dict[str, dict[Any, list[float]]] = defaultdict(lambda: defaultdict(list))
    manual_trial_errs: dict[str, list[float]] = defaultdict(list)
    stats_text_cache: dict[str, str] = {}

    for idx, t in enumerate(fid):
        iv = f"{t['interval_s']}s"
        mode = str(t.get("load_mode") or "steady")
        if t.get("measured_interval_mean_s") is not None:
            cadence_by_arm[iv].append(float(t["measured_interval_mean_s"]))
        job_id = str(t.get("job_id") or "")
        stats = stats_by_job.get(job_id)
        err_pct = t.get("energy_err_pct")
        if err_pct is None:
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

        if stats is not None or archive_root is not None:
            fidelity_adequacy[(iv, mode)].append(
                _assess_job_sampling_adequacy(
                    job_id,
                    stats,
                    trial=t,
                    archive_root=archive_root,
                    hpc_bin=hpc_bin,
                    text_cache=stats_text_cache,
                )
            )

        # Issue #6: compute exact [s0, s1] manual_loop fidelity error directly from
        # truth/fidelity-*/manual.csv vs nvml_ref.jsonl (strictly clipped within [win_start, win_end],
        # never using +/-1s padded manual_baselines.json against unpadded nvml_truth_summary.json).
        if truth_dir is not None and t.get("truth_subdir"):
            sub = truth_dir / str(t["truth_subdir"])
            manual_csv = sub / "manual.csv"
            nvml_file = sub / "nvml_ref.jsonl"
            if manual_csv.is_file() and nvml_file.is_file() and manual_csv.stat().st_size > 0:
                samples = eval_baselines.load_nvidia_smi_csv(manual_csv, naive_tz=dt.UTC)
                win_start, win_end = _manual_fidelity_window_bounds(t, sub)
                if win_start is not None and win_end is not None:
                    clipped = [s for s in samples if win_start <= s.ts <= win_end]
                else:
                    clipped = list(samples)
                if len(clipped) >= 2:
                    s0 = min(s.ts for s in clipped)
                    s1 = max(s.ts for s in clipped)
                    man_e = eval_baselines.analyze_manual_naive(clipped).get("energy_j")
                    ref_e = eval_baselines.nvml_ref_summary(nvml_file, start_s=s0, end_s=s1).get("energy_j")
                    if man_e is not None and ref_e is not None and float(ref_e) > 0.0:
                        m_err = 100.0 * (float(man_e) - float(ref_e)) / float(ref_e)
                        blk_key = t.get("block") if t.get("block") is not None else f"trial-{idx}"
                        manual_block_errs[mode][blk_key].append(m_err)
                        manual_trial_errs[mode].append(m_err)

    def _summarize_adequacy_cell(records: Sequence[dict[str, Any]]) -> dict[str, Any] | None:
        warned_recs = [r for r in records if r.get("warned")]
        if not warned_recs:
            return None
        kinds = [str(r.get("kind") or "") for r in warned_recs]
        if "low_sample" in kinds:
            kind, marker, latex_marker = "low_sample", "†", r"\dagger"
        else:
            kind, marker, latex_marker = "rapid_swing", "‡", r"\ddagger"
        return {
            "warning_kind": kind,
            "warning_marker": marker,
            "warning_latex_marker": latex_marker,
            "warned_count": len(warned_recs),
            "total_count": len(records),
            "adequacy_sources": sorted({str(r.get("source") or "") for r in warned_recs}),
        }

    def _manual_mode_stat(mode: str) -> dict[str, Any]:
        blocks = manual_block_errs.get(mode) or {}
        if not blocks:
            return mean_ci95([])
        sorted_keys = sorted(blocks, key=lambda k: (0, int(k)) if isinstance(k, int) else (1, str(k)))
        block_means = [sum(blocks[k]) / len(blocks[k]) for k in sorted_keys]
        stat = mean_ci95(block_means)
        stat["n_blocks"] = len(sorted_keys)
        stat["n_trials"] = len(manual_trial_errs.get(mode) or [])
        return stat

    arm_order = [
        a
        for a in ("off", "manual_loop", "30s", "5s", "2s", "1s")
        if a in p99_by_arm
        or any(k[0] == a for k in fidelity_err)
        or (a == "manual_loop" and (manual_trial_errs.get("steady") or manual_trial_errs.get("bursty")))
    ]
    used_markers: set[str] = set()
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
        if arm == "manual_loop":
            steady_stat = _manual_mode_stat("steady")
            bursty_stat = _manual_mode_stat("bursty")
        else:
            steady_stat = mean_ci95(fidelity_err.get((arm, "steady"), []))
            bursty_stat = mean_ci95(fidelity_err.get((arm, "bursty"), []))
            st_adq = _summarize_adequacy_cell(fidelity_adequacy.get((arm, "steady"), []))
            if st_adq is not None and steady_stat.get("mean") is not None:
                steady_stat.update(st_adq)
                used_markers.add(st_adq["warning_kind"])
            bu_adq = _summarize_adequacy_cell(fidelity_adequacy.get((arm, "bursty"), []))
            if bu_adq is not None and bursty_stat.get("mean") is not None:
                bursty_stat.update(bu_adq)
                used_markers.add(bu_adq["warning_kind"])

        rows.append(
            {
                "arm": arm,
                "n_perturbation": len(p99_vals),
                "p99_ms": mean_ci95(p99_vals),
                "p99_delta_ms": p99_delta_ms,
                "p99_delta_pct": p99_delta_pct,
                "steady_err_pct": steady_stat,
                "bursty_err_pct": bursty_stat,
                "measured_interval_s": mean_ci95(cadence_by_arm.get(arm, [])),
                "sampler_step_rpcs": mean_ci95(step_rpcs_by_arm.get(arm, [])),
                "net_total_rpcs": mean_ci95(net_rpcs_by_arm.get(arm, [])),
            }
        )

    warning_notes: dict[str, dict[str, str]] = {}
    if "low_sample" in used_markers:
        warning_notes["dagger"] = {
            "symbol": "†",
            "latex": r"\dagger",
            "kind": "low_sample",
            "description": "Flagged undersampled (<=10 samples; energy comparison blocked by hpc-compose).",
        }
    if "rapid_swing" in used_markers:
        warning_notes["ddagger"] = {
            "symbol": "‡",
            "latex": r"\ddagger",
            "kind": "rapid_swing",
            "description": "Flagged rapid-swing bursty aliasing warning (>=6 reversals, rate >=35%, interval >1s); recommend 1s.",
        }

    return {
        "equiv_margin_pct": equiv_margin_pct,
        "equiv_test": "tost_alpha_0.025_via_95pct_ci",
        "sdiag_resets_skipped": sdiag_resets_skipped,
        "warning_notes": warning_notes,
        "rows": rows,
    }


def _is_real_number(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def validate_lifecycle_payload(payload: Any) -> dict[str, Any] | None:
    """Validates `--lifecycle-json` in either structured per-rep format or legacy list format.

    Structured format:
      `{"tool_version": ..., "reps": N, "drills": [{"id": ..., "scenario": ..., "repetitions": [{"rep": 1, "passed": true, ...}]}]}`
    Raises `ValueError` if any structured drill or per-rep numeric invariant fails.
    """
    if payload is None:
        return None

    if isinstance(payload, list):
        if not payload:
            return None
        drills_out: list[dict[str, Any]] = []
        passed_drills = 0
        rep_counts: set[int] = set()
        for idx, item in enumerate(payload):
            if not isinstance(item, dict):
                raise ValueError(f"legacy lifecycle row {idx} must be a JSON object")  # noqa: TRY004  # documented ValueError contract for invalid payloads
            res_str = str(item.get("result") or "")
            passed_flag = item.get("passed")
            if isinstance(passed_flag, bool):
                ok = passed_flag
            else:
                m = re.match(r"^\s*(\d+)\s*/\s*(\d+)\b", res_str)
                if m:
                    num, den = int(m.group(1)), int(m.group(2))
                    ok = den > 0 and num == den
                    if den > 0:
                        rep_counts.add(den)
                else:
                    ok = bool(res_str) and "fail" not in res_str.lower()
            if ok:
                passed_drills += 1
            drills_out.append(
                {
                    "id": str(item.get("id") or f"drill_{idx + 1}"),
                    "scenario": str(item.get("scenario") or ""),
                    "tier": str(item.get("tier") or ""),
                    "passed": ok,
                    "result": res_str,
                }
            )
        reps = next(iter(rep_counts)) if len(rep_counts) == 1 else None
        return {
            "format": "legacy_list",
            "tool_version": None,
            "reps": reps,
            "drills_total": len(payload),
            "drills_passed": passed_drills,
            "repetitions_total": (reps * len(payload)) if reps is not None else None,
            "repetitions_passed": (reps * passed_drills) if reps is not None else None,
            "all_passed": passed_drills == len(payload),
            "drills": drills_out,
        }

    if not isinstance(payload, dict):
        raise ValueError("lifecycle JSON must be a structured object or legacy list")  # noqa: TRY004  # documented ValueError contract for invalid payloads

    drills = payload.get("drills")
    if not isinstance(drills, list) or not drills:
        raise ValueError("structured lifecycle JSON must contain a non-empty 'drills' list")

    if "all_passed" in payload and payload["all_passed"] is not True:
        raise ValueError(f"structured lifecycle report has all_passed={payload['all_passed']!r}")

    declared_reps = payload.get("reps")
    if declared_reps is not None and (
        not isinstance(declared_reps, int) or isinstance(declared_reps, bool) or declared_reps < 1
    ):
        raise ValueError(f"structured lifecycle 'reps' must be a positive int, got {declared_reps!r}")

    drills_summary: list[dict[str, Any]] = []
    total_reps = 0
    passed_reps = 0
    observed_rep_counts: set[int] = set()

    non_neg_keys = (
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

    for d_idx, drill in enumerate(drills):
        if not isinstance(drill, dict):
            raise ValueError(f"drill[{d_idx}] must be an object")  # noqa: TRY004  # documented ValueError contract for invalid payloads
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
        observed_rep_counts.add(len(reps_list))

        seen_rep_nums: list[int] = []
        drill_passed_reps = 0
        for r_idx, rep in enumerate(reps_list):
            if not isinstance(rep, dict):
                raise ValueError(f"drill '{drill_id}' repetition[{r_idx}] must be an object")  # noqa: TRY004  # documented ValueError contract for invalid payloads
            if "rep" in rep:
                rnum = rep["rep"]
                if not isinstance(rnum, int) or isinstance(rnum, bool) or rnum < 1:
                    raise ValueError(f"drill '{drill_id}' repetition[{r_idx}] invalid rep index {rnum!r}")
                seen_rep_nums.append(rnum)
            if rep.get("passed") is not True:
                raise ValueError(
                    f"drill '{drill_id}' repetition {rep.get('rep', r_idx + 1)} failed (passed={rep.get('passed')!r})"
                )

            # Validate numeric finiteness across top-level fields and optional nested `metrics`.
            merged_metrics: dict[str, Any] = {}
            nested_metrics = rep.get("metrics")
            if nested_metrics is not None:
                if not isinstance(nested_metrics, dict):
                    raise ValueError(f"drill '{drill_id}' repetition[{r_idx}] 'metrics' must be an object")
                for k, v in nested_metrics.items():
                    if _is_real_number(v) and not math.isfinite(float(v)):
                        raise ValueError(f"drill '{drill_id}' rep[{r_idx}] non-finite metric '{k}'")
                    merged_metrics[k] = v
            for k, v in rep.items():
                if _is_real_number(v) and not math.isfinite(float(v)):
                    raise ValueError(f"drill '{drill_id}' rep[{r_idx}] non-finite field '{k}'")
                merged_metrics[k] = v

            # Domain-specific numeric invariants whenever the corresponding fields are provided.
            for k in non_neg_keys:
                if (
                    k in merged_metrics
                    and merged_metrics[k] is not None
                    and (not _is_real_number(merged_metrics[k]) or float(merged_metrics[k]) < 0.0)
                ):
                    raise ValueError(
                        f"drill '{drill_id}' rep[{r_idx}] invariant violated: {k}={merged_metrics[k]!r} < 0"
                    )
            for cov_key in ("coverage_ratio", "hpc_coverage_ratio"):
                if cov_key in merged_metrics and merged_metrics[cov_key] is not None:
                    cr = float(merged_metrics[cov_key])
                    if not (0.0 <= cr <= 1.0):
                        raise ValueError(
                            f"drill '{drill_id}' rep[{r_idx}] {cov_key}={cr} outside [0, 1]"
                        )
            if (
                "stale_active_services" in merged_metrics
                and merged_metrics["stale_active_services"] is not None
                and int(merged_metrics["stale_active_services"]) != 0
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] stale_active_services={merged_metrics['stale_active_services']} != 0"
                )
            if (
                "verification_errors" in merged_metrics
                and merged_metrics["verification_errors"] is not None
                and int(merged_metrics["verification_errors"]) != 0
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] verification_errors={merged_metrics['verification_errors']} != 0"
                )
            if (
                "gpu_idle_warnings" in merged_metrics
                and merged_metrics["gpu_idle_warnings"] is not None
                and int(merged_metrics["gpu_idle_warnings"]) != 0
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] gpu_idle_warnings={merged_metrics['gpu_idle_warnings']} != 0"
                )
            if "outage_excluded" in merged_metrics and merged_metrics["outage_excluded"] is not True:
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] expected outage_excluded=True, got {merged_metrics['outage_excluded']!r}"
                )
            if "conserved_within_tolerance" in merged_metrics and merged_metrics["conserved_within_tolerance"] is not True:
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] expected conserved_within_tolerance=True"
                )
            if (
                "salvaged_bytes" in merged_metrics
                and merged_metrics["salvaged_bytes"] is not None
                and int(merged_metrics["salvaged_bytes"]) <= 0
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] expected salvaged_bytes > 0, got {merged_metrics['salvaged_bytes']!r}"
                )
            if (
                "driver_restart_count" in merged_metrics
                and merged_metrics["driver_restart_count"] is not None
                and int(merged_metrics["driver_restart_count"]) < 1
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] expected driver_restart_count >= 1"
                )
            if (
                "server_restart_count" in merged_metrics
                and merged_metrics["server_restart_count"] is not None
                and int(merged_metrics["server_restart_count"]) != 0
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] expected server_restart_count == 0"
                )
            if (
                "observed_nodes" in merged_metrics
                and "expected_nodes" in merged_metrics
                and merged_metrics["observed_nodes"] is not None
                and merged_metrics["expected_nodes"] is not None
            ):
                obs_n = int(merged_metrics["observed_nodes"])
                exp_n = int(merged_metrics["expected_nodes"])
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
                    div_key in merged_metrics
                    and merged_metrics[div_key] is not None
                    and float(merged_metrics[div_key]) <= 0.0
                ):
                    raise ValueError(
                        f"drill '{drill_id}' rep[{r_idx}] expected positive {div_key}, got {merged_metrics[div_key]!r}"
                    )
            if (
                "manual_naive_error_j" in merged_metrics
                and merged_metrics["manual_naive_error_j"] is not None
                and abs(float(merged_metrics["manual_naive_error_j"])) <= 100.0
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] expected |manual_naive_error_j| > 100 J, got {merged_metrics['manual_naive_error_j']!r}"
                )
            truth_key = "analytic_truth_j" if "analytic_truth_j" in merged_metrics else "truth_energy_j"
            if (
                "hpc_energy_j" in merged_metrics
                and truth_key in merged_metrics
                and merged_metrics["hpc_energy_j"] is not None
                and merged_metrics[truth_key] is not None
            ):
                tol = float(merged_metrics.get("energy_tolerance_j", 450.0))
                if float(merged_metrics["hpc_energy_j"]) > float(merged_metrics[truth_key]) + tol:
                    raise ValueError(
                        f"drill '{drill_id}' rep[{r_idx}] lower-bound violated: "
                        f"hpc_energy_j={merged_metrics['hpc_energy_j']} > {truth_key}={merged_metrics[truth_key]} + {tol}"
                    )
            cons_diff = merged_metrics.get("conservation_diff_j")
            if cons_diff is None:
                cons_diff = merged_metrics.get("conservation_delta_j")
            if (
                cons_diff is not None
                and "conservation_tolerance_j" in merged_metrics
                and merged_metrics["conservation_tolerance_j"] is not None
                and abs(float(cons_diff)) > float(merged_metrics["conservation_tolerance_j"])
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] conservation diff exceeds tolerance: "
                    f"{cons_diff} vs {merged_metrics['conservation_tolerance_j']}"
                )
            if (
                "conservation_err_pct" in merged_metrics
                and "conservation_tolerance_pct" in merged_metrics
                and merged_metrics["conservation_err_pct"] is not None
                and merged_metrics["conservation_tolerance_pct"] is not None
                and abs(float(merged_metrics["conservation_err_pct"]))
                > float(merged_metrics["conservation_tolerance_pct"])
            ):
                raise ValueError(
                    f"drill '{drill_id}' rep[{r_idx}] conservation_err_pct exceeds tolerance"
                )

            drill_passed_reps += 1
            total_reps += 1
            passed_reps += 1

        if seen_rep_nums and sorted(seen_rep_nums) != list(range(1, len(reps_list) + 1)):
            raise ValueError(
                f"drill '{drill_id}' repetition indices {seen_rep_nums} must be contiguous 1..{len(reps_list)}"
            )

        drills_summary.append(
            {
                "id": drill_id,
                "scenario": str(drill.get("scenario") or drill_id),
                "tier": str(drill.get("tier") or "dev-cluster"),
                "reps": len(reps_list),
                "passed_reps": drill_passed_reps,
                "passed": drill_passed_reps == len(reps_list),
            }
        )

    eff_reps = declared_reps if declared_reps is not None else (
        next(iter(observed_rep_counts)) if len(observed_rep_counts) == 1 else None
    )
    return {
        "format": "structured_per_rep",
        "tool_version": payload.get("tool_version"),
        "reps": eff_reps,
        "drills_total": len(drills_summary),
        "drills_passed": sum(1 for d in drills_summary if d["passed"]),
        "repetitions_total": total_reps,
        "repetitions_passed": passed_reps,
        "all_passed": total_reps > 0 and passed_reps == total_reps,
        "drills": drills_summary,
    }


def analyze_portability(
    trials: Sequence[dict[str, Any]],
    *,
    stats_by_job: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """Computes Pyxis vs. Apptainer startup (`model_load`) vs. `eval` duration & energy deltas."""
    port_trials = [t for t in trials if _scenario_of(t) == "portability"]
    if not port_trials:
        return None

    by_backend: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    block_order: dict[int, list[str]] = defaultdict(list)

    for idx, t in enumerate(port_trials):
        backend = str(t.get("backend") or t.get("arm") or "").strip().lower()
        if not backend:
            continue
        blk = int(t.get("block") or (idx // 2 + 1))
        block_order[blk].append(backend)
        job_id = str(t.get("job_id") or "")
        stats = stats_by_job.get(job_id) or {}
        summary = stats.get("summary") or {}
        phase_rows = (stats.get("phases") or {}).get("phases") or []

        ml_s = 0.0
        ml_j = 0.0
        ev_s = 0.0
        ev_j = 0.0
        has_ml = False
        has_ev = False
        for row in phase_rows:
            pname = str(row.get("name") or "")
            if pname == "model_load":
                has_ml = True
                ml_s += float(row.get("duration_seconds") or 0.0)
                if row.get("gpu_energy_joules") is not None:
                    ml_j += float(row.get("gpu_energy_joules") or 0.0)
            elif pname == "eval":
                has_ev = True
                ev_s += float(row.get("duration_seconds") or 0.0)
                if row.get("gpu_energy_joules") is not None:
                    ev_j += float(row.get("gpu_energy_joules") or 0.0)

        if has_ml:
            by_backend[backend]["model_load_s"].append(ml_s)
            by_backend[backend]["model_load_j"].append(ml_j)
        if has_ev:
            by_backend[backend]["eval_s"].append(ev_s)
            by_backend[backend]["eval_j"].append(ev_j)
        if summary.get("wall_seconds") is not None:
            by_backend[backend]["wall_s"].append(float(summary["wall_seconds"]))
        if summary.get("gpu_energy_joules") is not None:
            by_backend[backend]["total_j"].append(float(summary["gpu_energy_joules"]))

    pyxis = by_backend.get("pyxis")
    apptainer = by_backend.get("apptainer")
    if not pyxis or not apptainer:
        return None

    sorted_blocks = sorted(block_order)
    first_per_block = [block_order[b][0] for b in sorted_blocks if block_order[b]]
    order_alternated = len(first_per_block) >= 2 and all(
        a != b for a, b in itertools.pairwise(first_per_block)
    )

    ml_s_diff = welch_diff_ci95(pyxis["model_load_s"], apptainer["model_load_s"])
    ml_j_diff = welch_diff_ci95(pyxis["model_load_j"], apptainer["model_load_j"])
    ev_s_diff = welch_diff_ci95(pyxis["eval_s"], apptainer["eval_s"])
    ev_j_diff = welch_diff_ci95(pyxis["eval_j"], apptainer["eval_j"])
    wall_s_diff = welch_diff_ci95(pyxis["wall_s"], apptainer["wall_s"])
    tot_j_diff = welch_diff_ci95(pyxis["total_j"], apptainer["total_j"])

    app_ev_j_mean = mean_ci95(apptainer["eval_j"]).get("mean")
    ev_j_delta_pct = (
        round(100.0 * float(ev_j_diff["delta"]) / float(app_ev_j_mean), 2)
        if ev_j_diff.get("delta") is not None and app_ev_j_mean and float(app_ev_j_mean) > 0.0
        else None
    )
    app_ml_j_mean = mean_ci95(apptainer["model_load_j"]).get("mean")
    ml_j_delta_pct = (
        round(100.0 * float(ml_j_diff["delta"]) / float(app_ml_j_mean), 2)
        if ml_j_diff.get("delta") is not None and app_ml_j_mean and float(app_ml_j_mean) > 0.0
        else None
    )

    n_pyxis = len(pyxis["model_load_s"] or pyxis["wall_s"])
    n_apptainer = len(apptainer["model_load_s"] or apptainer["wall_s"])
    n_blocks = len(sorted_blocks)
    n_label = f"{n_blocks}x2" if n_pyxis == n_apptainer == n_blocks else f"{n_pyxis}+{n_apptainer}"

    summary_parts: list[str] = []
    if ml_s_diff.get("delta") is not None and ml_j_diff.get("delta") is not None:
        summary_parts.append(f"model_load: {ml_s_diff['delta']:+.1f} s ({ml_j_diff['delta']:+.0f} J)")
    if ev_s_diff.get("delta") is not None and ev_j_diff.get("delta") is not None:
        pct_str = f", {ev_j_delta_pct:+.1f}%" if ev_j_delta_pct is not None else ""
        summary_parts.append(f"eval: {ev_s_diff['delta']:+.1f} s ({ev_j_diff['delta']:+.0f} J{pct_str})")

    return {
        "scenario": "Pyxis vs. Apptainer (Pyxis - Apptainer)",
        "tier": "replay, real RTX 4090",
        "n_blocks": n_blocks,
        "n_pyxis": n_pyxis,
        "n_apptainer": n_apptainer,
        "n_label": n_label,
        "order_alternated": order_alternated,
        "delta_direction": "pyxis_minus_apptainer",
        "pyxis": {
            "model_load_s": mean_ci95(pyxis["model_load_s"]),
            "model_load_j": mean_ci95(pyxis["model_load_j"]),
            "eval_s": mean_ci95(pyxis["eval_s"]),
            "eval_j": mean_ci95(pyxis["eval_j"]),
            "wall_s": mean_ci95(pyxis["wall_s"]),
            "total_j": mean_ci95(pyxis["total_j"]),
        },
        "apptainer": {
            "model_load_s": mean_ci95(apptainer["model_load_s"]),
            "model_load_j": mean_ci95(apptainer["model_load_j"]),
            "eval_s": mean_ci95(apptainer["eval_s"]),
            "eval_j": mean_ci95(apptainer["eval_j"]),
            "wall_s": mean_ci95(apptainer["wall_s"]),
            "total_j": mean_ci95(apptainer["total_j"]),
        },
        "deltas": {
            "model_load_s": ml_s_diff,
            "model_load_j": ml_j_diff,
            "model_load_j_pct": ml_j_delta_pct,
            "eval_s": ev_s_diff,
            "eval_j": ev_j_diff,
            "eval_j_pct": ev_j_delta_pct,
            "wall_s": wall_s_diff,
            "total_j": tot_j_diff,
        },
        "summary_text": "; ".join(summary_parts),
    }


def analyze_blackout_and_integrity(
    trials: Sequence[dict[str, Any]],
    *,
    stats_by_job: dict[str, dict[str, Any]],
    truth_dir: Path | None = None,
    report_inclusions: dict[str, dict[str, Any]] | None = None,
    undersampled_diff_model: dict[str, Any] | None = None,
    undersampled_diff_models: dict[str, dict[str, Any]] | None = None,
    archive_root: Path | None = None,
    hpc_bin: str = "hpc-compose",
    canary_audit: dict[str, Any] | None = None,
    lifecycle_summary: dict[str, Any] | None = None,
    portability: dict[str, Any] | None = None,
    energy_tolerance_j: float | None = None,
    sampler_timeout_s: float = 2.0,
) -> dict[str, Any]:
    """Computes Table 2: bare-metal RTX 4090 undersampling & blackout validity, portability, and audits."""
    inclusions = report_inclusions or {}
    group_a: list[dict[str, Any]] = []
    stats_text_cache: dict[str, str] = {}

    # Row 1: All clean RTX 4090 30s undersampled runs (fidelity + perturbation, 6-7 samples, n=11).
    undersampled_trials = [t for t in trials if _is_clean_undersampled_trial(t)]
    if undersampled_trials:
        per_job_models = undersampled_diff_models or {}
        fallback_model = undersampled_diff_model or {}

        u_scores_naive: list[dict[str, Any]] = []
        u_scores_careful: list[dict[str, Any]] = []
        u_scores_hpc: list[dict[str, Any]] = []
        sample_counts: list[int] = []
        cov_ratios: list[float] = []
        stats_warned_count = 0
        diff_blocked_count = 0
        diff_checked_count = 0

        for t in undersampled_trials:
            job_id = str(t.get("job_id") or "")
            stats = stats_by_job.get(job_id) or {}
            summary = stats.get("summary") or {}
            adequacy = _assess_job_sampling_adequacy(
                job_id,
                stats,
                trial=t,
                archive_root=archive_root,
                hpc_bin=hpc_bin,
                text_cache=stats_text_cache,
            )
            if adequacy.get("sample_count") is not None:
                sample_counts.append(int(adequacy["sample_count"]))

            cov = eval_baselines.reported_coverage_ratio(
                {
                    "coverage_ratio": summary.get("coverage_ratio"),
                    "observed_s": summary.get("observed_seconds"),
                    "uncovered_s": summary.get("uncovered_seconds"),
                }
            )
            if cov is not None:
                cov_ratios.append(cov)
            careful_rep = {
                "coverage_ratio": cov,
                "observed_s": summary.get("observed_seconds"),
                "uncovered_s": summary.get("uncovered_seconds"),
            }
            careful_gated = bool(eval_baselines.careful_manual_excluded(careful_rep))

            job_model = per_job_models.get(job_id) or fallback_model
            if job_model:
                diff_checked_count += 1
            diff_inclusions: dict[str, dict[str, Any]] = {}
            for item in job_model.get("run_inclusions") or []:
                if isinstance(item, dict) and item.get("job_id") is not None:
                    diff_inclusions[str(item["job_id"])] = item
            diff_runs: dict[str, dict[str, Any]] = {}
            for item in job_model.get("runs") or []:
                if isinstance(item, dict) and item.get("job_id") is not None:
                    diff_runs[str(item["job_id"])] = item
            energy_agg_blocked = any(
                isinstance(agg, dict)
                and agg.get("metric") in ("gpu_energy_wh", "gpu_energy_joules")
                and agg.get("comparable") is False
                and (
                    not agg.get("not_comparable_reason")
                    or any(
                        tok in str(agg.get("not_comparable_reason")).lower()
                        for tok in ("too few", "undersamp", "coarse")
                    )
                )
                for agg in (job_model.get("aggregates") or [])
            )

            inc = diff_inclusions.get(job_id) or inclusions.get(job_id)
            diff_run = diff_runs.get(job_id)
            diff_run_adq = diff_run.get("sampling_adequacy") if isinstance(diff_run, dict) else None
            diff_warned = isinstance(diff_run_adq, dict) and (
                str(diff_run_adq.get("tier") or "").lower() in ("coarse", "insufficient")
                or bool(diff_run_adq.get("warning"))
            )
            inc_blocked = isinstance(inc, dict) and (
                inc.get("included_by_default") is False
                or bool(inc.get("energy_excluded"))
                or bool(inc.get("energy_blocked"))
                or bool(inc.get("sampling_blocked"))
            )
            job_in_diff = (not diff_inclusions) or (job_id in diff_inclusions)
            hpc_warned = bool(adequacy.get("binary_warned")) or diff_warned
            hpc_blocked = inc_blocked or (energy_agg_blocked and job_in_diff) or bool(adequacy.get("blocks_energy"))
            if hpc_warned:
                stats_warned_count += 1
            if hpc_blocked:
                diff_blocked_count += 1

            u_scores_naive.append(
                {
                    "bound_sound": None,
                    "disclosure_accurate": False,
                    "gated_excluded": False,
                    "all_passed": False,
                }
            )
            u_scores_careful.append(
                {
                    "bound_sound": None,
                    "disclosure_accurate": False,
                    "gated_excluded": careful_gated,
                    "all_passed": False,
                }
            )
            u_scores_hpc.append(
                {
                    "bound_sound": None,
                    "disclosure_accurate": hpc_warned,
                    "gated_excluded": hpc_blocked,
                    "all_passed": hpc_warned and hpc_blocked,
                }
            )

        uniq_samples = sorted(set(sample_counts))
        if len(uniq_samples) == 1:
            u_label = f"RTX 4090 30s undersampled ({uniq_samples[0]} samples)"
        elif uniq_samples:
            u_label = f"RTX 4090 30s undersampled ({uniq_samples[0]}-{uniq_samples[-1]} samples)"
        else:
            u_label = "RTX 4090 30s undersampled (6-7 samples)"

        group_a.append(
            {
                "scenario": u_label,
                "tier": "replay, real RTX 4090",
                "kind": "undersampled",
                "n": len(undersampled_trials),
                "naive": _method_rates(u_scores_naive),
                "careful": _method_rates(u_scores_careful),
                "hpc_compose": _method_rates(u_scores_hpc),
                "stats_warned_count": stats_warned_count,
                "diff_blocked_count": diff_blocked_count,
                "diff_checked": diff_checked_count == len(undersampled_trials),
                "diff_checked_count": diff_checked_count,
                "mean_sample_count": round(sum(sample_counts) / len(sample_counts), 2) if sample_counts else None,
                "mean_coverage_ratio": round(sum(cov_ratios) / len(cov_ratios), 4) if cov_ratios else None,
            }
        )

    # Rows 2+ : RTX 4090 load-transition blackouts (30s, 120s).
    blackout_trials = [t for t in trials if _scenario_of(t) == "blackout"]
    by_gap: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for t in blackout_trials:
        by_gap[int(t.get("inject_blackout_s") or 0)].append(t)

    for gap_s in sorted(by_gap):
        gap_trials = by_gap[gap_s]
        scores_naive: list[dict[str, Any]] = []
        scores_careful: list[dict[str, Any]] = []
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
                        if not isinstance(manual_naive, dict):
                            manual_naive = mb.get("manual_naive") if isinstance(mb.get("manual_naive"), dict) else mb.get("naive")
                        if not isinstance(manual_gap, dict):
                            manual_gap = mb.get("manual_gap_aware") if isinstance(mb.get("manual_gap_aware"), dict) else mb.get("gap_aware")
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
                scores_careful.append(
                    eval_baselines.score_validity_rule(
                        truth_energy_j=float(truth_j),
                        reported=manual_gap,
                        injected_gap_s=float(gap_s),
                        expected_interval_s=manual_iv,
                        energy_tolerance_j=energy_tolerance_j,
                        sampler_timeout_s=sampler_timeout_s,
                        excluded_by_pipeline=eval_baselines.careful_manual_excluded(manual_gap),
                    )
                )
        row_a: dict[str, Any] = {
            "scenario": f"RTX 4090 {gap_s}s load-transition blackout",
            "tier": "replay, real RTX 4090",
            "kind": "blackout",
            "n": len(scores_hpc),
            "naive": _method_rates(scores_naive),
            "careful": _method_rates(scores_careful),
            "hpc_compose": _method_rates(scores_hpc),
            "gate_observed_count": sum(1 for s in scores_hpc if s.get("gate_observed")),
        }
        if skipped_count:
            row_a["skipped_count"] = skipped_count
        group_a.append(row_a)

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
                "check": "RO-Crate 1.1 (Process Run Crate 0.5) + SHA256SUMS",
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

    out: dict[str, Any] = {
        "group_a": group_a,
        "portability": portability,
        "group_c": group_c,
    }
    if lifecycle_summary is not None:
        out["devcluster_lifecycle"] = lifecycle_summary
    return out


def _rate(scores: Sequence[dict[str, Any]], key: str) -> str:
    if not scores or all(s.get(key) is None for s in scores):
        return "—"
    return f"{sum(1 for s in scores if s.get(key))}/{len(scores)}"


def _method_rates(scores: Sequence[dict[str, Any]]) -> dict[str, str]:
    return {
        "all_passed": _rate(scores, "all_passed"),
        "bound_sound": _rate(scores, "bound_sound"),
        "disclosure_accurate": _rate(scores, "disclosure_accurate"),
        "gated_excluded": _rate(scores, "gated_excluded"),
    }


def _collect_phase_eval_cell(
    cell_trials: Sequence[dict[str, Any]],
    *,
    tier: str,
    mode: str,
    stats_by_job: dict[str, dict[str, Any]],
) -> tuple[dict[str, Any], list[float], list[float], list[float], list[float], int | None]:
    phase_buckets: dict[str, list[float]] = defaultdict(list)
    total_s_vals: list[float] = []
    total_j_vals: list[float] = []
    total_wh_vals: list[float] = []
    overhead_j_vals: list[float] = []
    whole_j_per_sample: list[float] = []
    eval_j_per_sample: list[float] = []
    limits: list[int] = []

    for t in cell_trials:
        job_id = str(t.get("job_id") or "")
        stats = stats_by_job.get(job_id) or {}
        summary = stats.get("summary") or {}
        phases_report = stats.get("phases") or {}
        phase_rows = phases_report.get("phases") or []
        limit = float((t.get("env") or {}).get("LM_EVAL_LIMIT") or t.get("eval_samples") or 64)
        limits.append(round(limit))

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
        if total_j > 0.0:
            total_j_vals.append(total_j)
            if eval_j > 0.0:
                overhead_j_vals.append(total_j - eval_j)
        if limit > 0.0 and total_j > 0.0:
            whole_j_per_sample.append(total_j / limit)
        if limit > 0.0 and eval_j > 0.0:
            eval_j_per_sample.append(eval_j / limit)

    cell = {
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
    eff_limit = limits[0] if limits and len(set(limits)) == 1 else (limits[0] if limits else None)
    return cell, whole_j_per_sample, eval_j_per_sample, overhead_j_vals, total_j_vals, eff_limit


def analyze_phase_eval(
    trials: Sequence[dict[str, Any]],
    *,
    stats_by_job: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Computes phase-attributed GPU time, J/sample, ranking inversion, and implied/measured break-even."""
    pe = [t for t in trials if _scenario_of(t) == "phase-eval"]
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for t in pe:
        tier = str(t.get("duration_tier") or "short")
        mode = str(t.get("serving_mode") or "cuda_graph")
        grouped[(tier, mode)].append(t)

    raw_whole: dict[tuple[str, str], list[float]] = {}
    raw_eval: dict[tuple[str, str], list[float]] = {}
    raw_overhead: dict[tuple[str, str], list[float]] = {}
    raw_total_j: dict[tuple[str, str], list[float]] = {}
    tier_limits: dict[str, int] = {}
    cells: list[dict[str, Any]] = []

    for tier in ("short", "long"):
        for mode in ("cuda_graph", "enforce_eager"):
            cell_trials = grouped.get((tier, mode), [])
            if not cell_trials:
                continue
            cell, w_jps, e_jps, ov_j, tot_j, lim = _collect_phase_eval_cell(
                cell_trials, tier=tier, mode=mode, stats_by_job=stats_by_job
            )
            raw_whole[(tier, mode)] = w_jps
            raw_eval[(tier, mode)] = e_jps
            raw_overhead[(tier, mode)] = ov_j
            raw_total_j[(tier, mode)] = tot_j
            if lim is not None:
                tier_limits[tier] = lim
            cells.append(cell)

    def _contrast_lists(cg: Sequence[float], eg: Sequence[float]) -> dict[str, Any]:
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

    def _contrast(tier: str, store: dict[tuple[str, str], list[float]]) -> dict[str, Any]:
        return _contrast_lists(store.get((tier, "cuda_graph"), []), store.get((tier, "enforce_eager"), []))

    short_whole = _contrast("short", raw_whole)
    short_eval = _contrast("short", raw_eval)
    long_whole = _contrast("long", raw_whole)
    long_eval = _contrast("long", raw_eval)

    def _inverted(whole_c: dict[str, Any], eval_c: dict[str, Any]) -> bool:
        ww, ew = whole_c.get("ci_winner"), eval_c.get("ci_winner")
        return ww in ("cuda_graph", "enforce_eager") and ew in ("cuda_graph", "enforce_eager") and ww != ew

    # Issue #4: implied energy break-even range from Short/Long phase-eval overhead & eval slope.
    tier_breakeven: dict[str, dict[str, Any]] = {}
    point_estimates: list[float] = []
    for tier in ("short", "long"):
        cg_ov = raw_overhead.get((tier, "cuda_graph"), [])
        eg_ov = raw_overhead.get((tier, "enforce_eager"), [])
        cg_ev = raw_eval.get((tier, "cuda_graph"), [])
        eg_ev = raw_eval.get((tier, "enforce_eager"), [])
        if cg_ov and eg_ov and cg_ev and eg_ev:
            ov_diff = welch_diff_ci95(cg_ov, eg_ov)  # extra fixed energy for cuda_graph
            ev_save = welch_diff_ci95(eg_ev, cg_ev)  # per-sample eval savings of cuda_graph
            ov_d = ov_diff.get("delta")
            sv_d = ev_save.get("delta")
            implied = (ov_d / sv_d) if (ov_d is not None and sv_d is not None and ov_d > 0.0 and sv_d > 0.0) else None
            ci_lo_s = None
            ci_hi_s = None
            if (
                ov_diff.get("ci_lo") is not None
                and ov_diff.get("ci_hi") is not None
                and ev_save.get("ci_lo") is not None
                and ev_save.get("ci_hi") is not None
                and ov_diff["ci_lo"] > 0.0
                and ev_save["ci_lo"] > 0.0
                and ev_save["ci_hi"] > 0.0
            ):
                ci_lo_s = round(ov_diff["ci_lo"] / ev_save["ci_hi"], 1)
                ci_hi_s = round(ov_diff["ci_hi"] / ev_save["ci_lo"], 1)
            if implied is not None:
                point_estimates.append(implied)
            tier_breakeven[tier] = {
                "samples": tier_limits.get(tier),
                "overhead_delta_j": ov_diff,
                "eval_savings_j_per_sample": ev_save,
                "implied_samples": round(implied, 1) if implied is not None else None,
                "ci_low_samples": ci_lo_s,
                "ci_high_samples": ci_hi_s,
            }

    linear_two_point = None
    if (
        tier_limits.get("short")
        and tier_limits.get("long")
        and tier_limits["long"] > tier_limits["short"]
        and raw_total_j.get(("short", "cuda_graph"))
        and raw_total_j.get(("long", "cuda_graph"))
        and raw_total_j.get(("short", "enforce_eager"))
        and raw_total_j.get(("long", "enforce_eager"))
    ):
        n1, n2 = float(tier_limits["short"]), float(tier_limits["long"])
        s_cg = sum(raw_total_j[("short", "cuda_graph")]) / len(raw_total_j[("short", "cuda_graph")])
        l_cg = sum(raw_total_j[("long", "cuda_graph")]) / len(raw_total_j[("long", "cuda_graph")])
        s_eg = sum(raw_total_j[("short", "enforce_eager")]) / len(raw_total_j[("short", "enforce_eager")])
        l_eg = sum(raw_total_j[("long", "enforce_eager")]) / len(raw_total_j[("long", "enforce_eager")])
        m_cg = (l_cg - s_cg) / (n2 - n1)
        m_eg = (l_eg - s_eg) / (n2 - n1)
        b_cg = s_cg - m_cg * n1
        b_eg = s_eg - m_eg * n1
        if m_eg > m_cg and b_cg > b_eg:
            linear_two_point = round((b_cg - b_eg) / (m_eg - m_cg), 1)

    breakeven: dict[str, Any] = {
        "tiers": tier_breakeven,
        "predicted_low_samples": round(min(point_estimates)) if point_estimates else None,
        "predicted_high_samples": round(max(point_estimates)) if point_estimates else None,
        "linear_two_point_samples": linear_two_point,
        "measured": None,
    }

    # Optional measured 500-sample breakeven trials when present in `campaign_manifest.json`.
    be_trials = [
        t
        for t in trials
        if _scenario_of(t) == "breakeven"
        or (_scenario_of(t) == "phase-eval" and str(t.get("duration_tier") or "") == "breakeven")
    ]
    if be_trials:
        be_by_mode: dict[str, list[dict[str, Any]]] = defaultdict(list)
        be_block_order: dict[int, list[str]] = defaultdict(list)
        for idx, t in enumerate(be_trials):
            mode = str(t.get("serving_mode") or "").strip()
            if not mode:
                arm = str(t.get("arm") or "")
                mode = "enforce_eager" if "eager" in arm else "cuda_graph"
            be_by_mode[mode].append(t)
            blk = int(t.get("block") or (idx // 2 + 1))
            be_block_order[blk].append(mode)

        be_cells: dict[str, dict[str, Any]] = {}
        be_raw_whole: dict[str, list[float]] = {}
        be_raw_eval: dict[str, list[float]] = {}
        be_limit: int | None = None
        for mode in ("cuda_graph", "enforce_eager"):
            m_trials = be_by_mode.get(mode, [])
            if not m_trials:
                continue
            c, w_jps, e_jps, _ov, _tot, lim = _collect_phase_eval_cell(
                m_trials, tier="breakeven", mode=mode, stats_by_job=stats_by_job
            )
            be_cells[mode] = c
            be_raw_whole[mode] = w_jps
            be_raw_eval[mode] = e_jps
            if lim is not None:
                be_limit = lim

        first_modes = [be_block_order[b][0] for b in sorted(be_block_order) if be_block_order[b]]
        be_alternated = len(first_modes) >= 2 and all(
            a != b for a, b in itertools.pairwise(first_modes)
        )
        be_whole_c = _contrast_lists(be_raw_whole.get("cuda_graph", []), be_raw_whole.get("enforce_eager", []))
        be_eval_c = _contrast_lists(be_raw_eval.get("cuda_graph", []), be_raw_eval.get("enforce_eager", []))
        breakeven["measured"] = {
            "samples": be_limit,
            "n_blocks": len(be_block_order),
            "n_cuda_graph": len(be_by_mode.get("cuda_graph", [])),
            "n_enforce_eager": len(be_by_mode.get("enforce_eager", [])),
            "order_alternated": be_alternated,
            "cells": be_cells,
            "whole_job": be_whole_c,
            "eval_only": be_eval_c,
            "cuda_graph_wins_whole_job": be_whole_c.get("ci_winner") == "cuda_graph",
        }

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
        "breakeven": breakeven,
    }


def _fmt_mean_ci(
    stat: dict[str, Any],
    *,
    decimals: int = 1,
    suffix: str = "",
    signed: bool = False,
) -> str:
    if stat.get("mean") is None:
        return "—"
    sign = "+" if signed else ""
    m = f"{float(stat['mean']):{sign}.{decimals}f}"
    kind = stat.get("interval_kind")
    if kind == "observed_range":
        lo = f"{float(stat['ci_lo']):{sign}.{decimals}f}"
        hi = f"{float(stat['ci_hi']):{sign}.{decimals}f}"
        return f"{m} [{lo}..{hi}]{suffix}"
    hw = stat.get("half_width")
    if kind == "t_ci95" and hw is not None:
        return f"{m} ± {float(hw):.{decimals}f}{suffix}"
    return f"{m}{suffix}"


def _fmt_err_cell_latex(stat: dict[str, Any], *, decimals: int = 1) -> str:
    if stat.get("mean") is None:
        return "---"
    m = f"{float(stat['mean']):+.{decimals}f}"
    kind = stat.get("interval_kind")
    hw = stat.get("half_width")
    if kind == "observed_range":
        lo = f"{float(stat['ci_lo']):+.{decimals}f}"
        hi = f"{float(stat['ci_hi']):+.{decimals}f}"
        core = f"{m}\\,[{lo}..{hi}]"
    elif kind == "t_ci95" and hw is not None:
        core = f"{m} \\pm {float(hw):.{decimals}f}"
    else:
        core = m
    lmark = stat.get("warning_latex_marker") or ""
    if lmark:
        return f"${core}^{{{lmark}}}$"
    return f"${core}$"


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
        st = _fmt_mean_ci(r["steady_err_pct"], signed=True, suffix=str(r["steady_err_pct"].get("warning_marker") or ""))
        bu = _fmt_mean_ci(r["bursty_err_pct"], signed=True, suffix=str(r["bursty_err_pct"].get("warning_marker") or ""))
        lines.append(
            f"| `{r['arm']}` | {p99_str} | {st} | {bu} | {_fmt_mean_ci(r['sampler_step_rpcs'], decimals=0)} |"
        )
    notes = t1.get("warning_notes") or {}
    if notes:
        parts = [f"{meta['symbol']} {meta['description']}" for meta in notes.values()]
        lines.extend(["", "Notes: " + " ".join(parts)])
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
        st = _fmt_err_cell_latex(r["steady_err_pct"])
        bu = _fmt_err_cell_latex(r["bursty_err_pct"])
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
        "| Scenario | Tier | n | Naive (B/D/G) | Careful (B/D/G) | `hpc-compose` (B/D/G) |",
        "| :--- | :--- | :---: | :---: | :---: | :---: |",
    ]
    for r in t2["group_a"]:
        lines.append(
            f"| {r['scenario']} | {r['tier']} | {r['n']} | {_fmt_triplet(r['naive'])} | "
            f"{_fmt_triplet(r['careful'])} | {_fmt_triplet(r['hpc_compose'])} |"
        )
    port = t2.get("portability")
    if isinstance(port, dict) and port.get("summary_text"):
        lines.extend(
            [
                "",
                "### Portability — Backend Comparison (Pyxis − Apptainer)",
                "",
                "| Scenario | Tier | n | Startup vs. Eval Delta |",
                "| :--- | :--- | :---: | :--- |",
                f"| {port['scenario']} | {port['tier']} | {port['n_label']} | {port['summary_text']} |",
            ]
        )
    if t2["group_c"]:
        lines.extend(["", "### Audits — Provenance & Redaction Verification", "", "| Verification Check | Result |", "| :--- | :--- |"])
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
        r"Scenario / Check & Tier & $n$ & Naive (B/D/G) & Careful (B/D/G) & \texttt{hpc-compose} (B/D/G) \\",
        r"\midrule",
    ]
    for r in t2["group_a"]:
        scenario_tex = re.sub(r"(\d)-(\d)", r"\1--\2", _tex_escape(r["scenario"]))
        lines.append(
            f"{scenario_tex} & {_tex_escape(r['tier'])} & {r['n']} & "
            f"{_tex_escape(_fmt_triplet(r['naive']))} & {_tex_escape(_fmt_triplet(r['careful']))} & "
            f"{_tex_escape(_fmt_triplet(r['hpc_compose']))} \\\\"
        )
    port = t2.get("portability")
    if isinstance(port, dict) and port.get("summary_text"):
        lines.append(r"\midrule")
        port_scenario_tex = _tex_escape(str(port["scenario"])).replace(" - ", " $-$ ")
        lines.append(
            f"{port_scenario_tex} & {_tex_escape(port['tier'])} & {_tex_escape(str(port['n_label']))} & "
            f"\\multicolumn{{3}}{{l}}{{{_tex_escape(str(port['summary_text']))}}} \\\\"
        )
    if t2["group_c"]:
        lines.append(r"\midrule")
        for c in t2["group_c"]:
            lines.append(
                f"{_tex_escape(c['check'])} & audit & \\multicolumn{{4}}{{l}}{{{_tex_escape(c['result'])}}} \\\\"
            )
    lines.extend([r"\bottomrule", r"\end{tabular}"])
    return "\n".join(lines) + "\n"


def render_paper_macros(
    t1: dict[str, Any],
    t2: dict[str, Any],
    pe: dict[str, Any],
    *,
    portability: dict[str, Any] | None = None,
    lifecycle_summary: dict[str, Any] | None = None,
) -> str:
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

    be = pe.get("breakeven") or {}
    if be.get("predicted_low_samples") is not None:
        lines.append(f"\\newcommand{{\\breakevenPredictedLowSamples}}{{{int(be['predicted_low_samples'])}}}")
    if be.get("predicted_high_samples") is not None:
        lines.append(f"\\newcommand{{\\breakevenPredictedHighSamples}}{{{int(be['predicted_high_samples'])}}}")
    measured_be = be.get("measured")
    if isinstance(measured_be, dict):
        if measured_be.get("samples") is not None:
            lines.append(f"\\newcommand{{\\breakevenMeasuredSamples}}{{{int(measured_be['samples'])}}}")
        if measured_be.get("n_blocks") is not None:
            lines.append(f"\\newcommand{{\\breakevenMeasuredBlocks}}{{{int(measured_be['n_blocks'])}}}")
        m_cells = measured_be.get("cells") or {}
        for mode, label in (("cuda_graph", "CudaGraph"), ("enforce_eager", "EnforceEager")):
            c = m_cells.get(mode) or {}
            wj = (c.get("whole_job_j_per_sample") or {}).get("mean")
            ej = (c.get("eval_only_j_per_sample") or {}).get("mean")
            if wj is not None:
                lines.append(f"\\newcommand{{\\breakevenMeasured{label}WholeJPerSample}}{{{wj:.1f}}}")
            if ej is not None:
                lines.append(f"\\newcommand{{\\breakevenMeasured{label}EvalJPerSample}}{{{ej:.1f}}}")
        w_diff = (measured_be.get("whole_job") or {}).get("diff") or {}
        if w_diff.get("delta") is not None:
            lines.append(f"\\newcommand{{\\breakevenMeasuredWholeDeltaJPerSample}}{{{float(w_diff['delta']):+.1f}}}")
        w_win = (measured_be.get("whole_job") or {}).get("ci_winner")
        if w_win is not None:
            w_win_tex = {"cuda_graph": "CUDA-graph", "enforce_eager": "Eager"}.get(
                str(w_win), _tex_escape(str(w_win))
            )
            lines.append(f"\\newcommand{{\\breakevenMeasuredWholeWinner}}{{{w_win_tex}}}")

    port = portability if portability is not None else t2.get("portability")
    if isinstance(port, dict):
        lines.append(f"\\newcommand{{\\portabilityBlocks}}{{{int(port['n_blocks'])}}}")
        py = port.get("pyxis") or {}
        ap = port.get("apptainer") or {}
        dl = port.get("deltas") or {}
        if (py.get("model_load_s") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityPyxisModelLoadS}}{{{float(py['model_load_s']['mean']):.1f}}}")
        if (ap.get("model_load_s") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityApptainerModelLoadS}}{{{float(ap['model_load_s']['mean']):.1f}}}")
        if (dl.get("model_load_s") or {}).get("delta") is not None:
            lines.append(f"\\newcommand{{\\portabilityModelLoadDeltaS}}{{{float(dl['model_load_s']['delta']):+.1f}}}")
        if (py.get("model_load_j") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityPyxisModelLoadJ}}{{{float(py['model_load_j']['mean']):.1f}}}")
        if (ap.get("model_load_j") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityApptainerModelLoadJ}}{{{float(ap['model_load_j']['mean']):.1f}}}")
        if (dl.get("model_load_j") or {}).get("delta") is not None:
            lines.append(f"\\newcommand{{\\portabilityModelLoadDeltaJ}}{{{float(dl['model_load_j']['delta']):+.1f}}}")
        if (py.get("eval_s") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityPyxisEvalS}}{{{float(py['eval_s']['mean']):.1f}}}")
        if (ap.get("eval_s") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityApptainerEvalS}}{{{float(ap['eval_s']['mean']):.1f}}}")
        if (dl.get("eval_s") or {}).get("delta") is not None:
            lines.append(f"\\newcommand{{\\portabilityEvalDeltaS}}{{{float(dl['eval_s']['delta']):+.1f}}}")
        if (py.get("eval_j") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityPyxisEvalJ}}{{{float(py['eval_j']['mean']):.1f}}}")
        if (ap.get("eval_j") or {}).get("mean") is not None:
            lines.append(f"\\newcommand{{\\portabilityApptainerEvalJ}}{{{float(ap['eval_j']['mean']):.1f}}}")
        if (dl.get("eval_j") or {}).get("delta") is not None:
            lines.append(f"\\newcommand{{\\portabilityEvalDeltaJ}}{{{float(dl['eval_j']['delta']):+.1f}}}")
        if dl.get("eval_j_pct") is not None:
            lines.append(f"\\newcommand{{\\portabilityEvalDeltaPct}}{{{float(dl['eval_j_pct']):+.1f}}}")

    lc = lifecycle_summary if lifecycle_summary is not None else t2.get("devcluster_lifecycle")
    if isinstance(lc, dict):
        if lc.get("drills_passed") is not None:
            lines.append(f"\\newcommand{{\\devclusterDrillsPassed}}{{{int(lc['drills_passed'])}}}")
        if lc.get("drills_total") is not None:
            lines.append(f"\\newcommand{{\\devclusterDrillsTotal}}{{{int(lc['drills_total'])}}}")
        if lc.get("reps") is not None:
            lines.append(f"\\newcommand{{\\devclusterDrillsReps}}{{{int(lc['reps'])}}}")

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
    undersampled_trials_main = [
        t for t in trials if _is_clean_undersampled_trial(t) and t.get("job_id")
    ]
    undersampled_ids = [str(t["job_id"]) for t in undersampled_trials_main]
    healthy_ref = next(
        (
            str(t["job_id"])
            for t in trials
            if _scenario_of(t) not in ("blackout",)
            and t.get("job_id")
            and str(t["job_id"]) not in undersampled_ids
            and t.get("metrics_enabled", True)
        ),
        None,
    ) or next(
        (str(t["job_id"]) for t in trials if _scenario_of(t) != "blackout" and t.get("job_id")),
        None,
    )
    healthy_ref_by_job: dict[str, str] = {}
    for t in undersampled_trials_main:
        jid = str(t["job_id"])
        scen = _scenario_of(t)
        mode = t.get("load_mode")
        peer = next(
            (
                str(x["job_id"])
                for x in trials
                if _scenario_of(x) == scen
                and x.get("load_mode") == mode
                and x.get("interval_s") == 5
                and x.get("job_id")
                and str(x["job_id"]) not in undersampled_ids
            ),
            None,
        ) or healthy_ref
        if peer:
            healthy_ref_by_job[jid] = peer
    inclusions = _load_report_inclusions(
        archive_root=args.archive_root,
        report_html=args.report_html,
        blackout_job_ids=blackout_ids,
        healthy_ref_job_id=healthy_ref,
        hpc_bin=args.hpc_compose_bin,
    )
    undersampled_diff_models = _load_undersampled_diff_models(
        archive_root=args.archive_root,
        report_html=args.report_html,
        undersampled_job_ids=undersampled_ids,
        healthy_ref_job_id=healthy_ref,
        healthy_ref_by_job=healthy_ref_by_job,
        hpc_bin=args.hpc_compose_bin,
    )

    canary = (
        json.loads(args.canary_audit_json.read_text(encoding="utf-8"))
        if args.canary_audit_json is not None and args.canary_audit_json.is_file()
        else None
    )
    lifecycle_raw = (
        json.loads(args.lifecycle_json.read_text(encoding="utf-8"))
        if args.lifecycle_json is not None and args.lifecycle_json.is_file()
        else None
    )
    lifecycle_summary = validate_lifecycle_payload(lifecycle_raw)

    t1 = analyze_perturbation_and_fidelity(
        trials,
        stats_by_job=stats_by_job,
        truth_dir=args.truth_dir,
        equiv_margin_pct=args.equiv_margin_pct,
        archive_root=args.archive_root,
        hpc_bin=args.hpc_compose_bin,
    )
    portability = analyze_portability(trials, stats_by_job=stats_by_job)
    t2 = analyze_blackout_and_integrity(
        trials,
        stats_by_job=stats_by_job,
        truth_dir=args.truth_dir,
        report_inclusions=inclusions,
        undersampled_diff_models=undersampled_diff_models,
        archive_root=args.archive_root,
        hpc_bin=args.hpc_compose_bin,
        canary_audit=canary,
        lifecycle_summary=lifecycle_summary,
        portability=portability,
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
    (args.out_dir / "paper_macros.tex").write_text(
        render_paper_macros(t1, t2, pe, portability=portability, lifecycle_summary=lifecycle_summary),
        encoding="utf-8",
    )
    print(f"Wrote Table 1, Table 2 (md+tex), phase_breakdown_data.json, and paper_macros.tex to {args.out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
