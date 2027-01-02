"""Phase-attributed evaluation and implied/measured break-even analyzers.

Pure Python 3.11+ stdlib only.
"""

from __future__ import annotations

import itertools
from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

from .models import (
    BreakevenAnalysis,
    MeasuredBreakeven,
    ModeContrast,
    PhaseEvalCell,
    PhaseEvalCellCollection,
    PhaseEvalRankings,
    PhaseEvalResult,
    TierBreakeven,
)
from .stats import mean_ci95_stat, welch_diff_ci95_stat


def _scenario_of(trial: Mapping[str, Any]) -> str:
    return str(trial.get("scenario") or "")


def collect_phase_eval_cell(
    cell_trials: Sequence[Mapping[str, Any]],
    *,
    tier: str,
    mode: str,
    stats_by_job: Mapping[str, Mapping[str, Any]],
) -> PhaseEvalCellCollection:
    """Aggregates phase durations and energy-per-sample stats for a single (tier, mode) cell."""
    phase_buckets: dict[str, list[float]] = defaultdict(list)
    total_s_vals: list[float] = []
    total_j_vals: list[float] = []
    total_wh_vals: list[float] = []
    overhead_j_vals: list[float] = []
    whole_j_per_sample: list[float] = []
    eval_j_per_sample: list[float] = []
    limits: list[int] = []

    for trial in cell_trials:
        job_id = str(trial.get("job_id") or "")
        stats = stats_by_job.get(job_id) or {}
        summary = stats.get("summary") or {}
        phase_rows = (stats.get("phases") or {}).get("phases") or []
        limit = float((trial.get("env") or {}).get("LM_EVAL_LIMIT") or trial.get("eval_samples") or 64)
        limits.append(round(limit))

        model_load_s = warmup_s = eval_active_s = eval_undecl_idle_s = teardown_s = unattr_s = 0.0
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
                clamped = min(dur, undecl)
                eval_undecl_idle_s += clamped
                eval_active_s += max(0.0, dur - clamped)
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

    cell = PhaseEvalCell(
        duration_tier=tier,
        serving_mode=mode,
        label="CUDA-graph" if mode == "cuda_graph" else "Eager",
        n=len(cell_trials),
        phases_s={key: mean_ci95_stat(vals) for key, vals in phase_buckets.items()},
        total_wall_s=mean_ci95_stat(total_s_vals),
        total_gpu_wh=mean_ci95_stat(total_wh_vals),
        whole_job_j_per_sample=mean_ci95_stat(whole_j_per_sample),
        eval_only_j_per_sample=mean_ci95_stat(eval_j_per_sample),
    )
    eff_limit = limits[0] if limits else None
    return PhaseEvalCellCollection(
        cell=cell,
        whole_j_per_sample=tuple(whole_j_per_sample),
        eval_j_per_sample=tuple(eval_j_per_sample),
        overhead_j_vals=tuple(overhead_j_vals),
        total_j_vals=tuple(total_j_vals),
        effective_limit=eff_limit,
    )


def _contrast_lists(cg: Sequence[float], eg: Sequence[float]) -> ModeContrast:
    if not cg or not eg:
        return ModeContrast(diff=None, ci_winner=None, point_winner=None)
    diff = welch_diff_ci95_stat(cg, eg)  # cuda_graph - enforce_eager (negative => cuda_graph wins)
    cg_mean = sum(cg) / len(cg)
    eg_mean = sum(eg) / len(eg)
    if cg_mean < eg_mean:
        point_winner = "cuda_graph"
    elif eg_mean < cg_mean:
        point_winner = "enforce_eager"
    else:
        point_winner = "tie"
    if diff.ci_lo is not None and diff.ci_hi is not None:
        if diff.ci_hi < 0.0:
            ci_winner = "cuda_graph"
        elif diff.ci_lo > 0.0:
            ci_winner = "enforce_eager"
        else:
            ci_winner = "inconclusive"
    else:
        ci_winner = "inconclusive"
    return ModeContrast(diff=diff, ci_winner=ci_winner, point_winner=point_winner)


def _is_ranking_inverted(whole_c: ModeContrast, eval_c: ModeContrast) -> bool:
    return (
        whole_c.ci_winner in ("cuda_graph", "enforce_eager")
        and eval_c.ci_winner in ("cuda_graph", "enforce_eager")
        and whole_c.ci_winner != eval_c.ci_winner
    )


def _compute_tier_breakeven(
    raw_overhead: Mapping[tuple[str, str], Sequence[float]],
    raw_eval: Mapping[tuple[str, str], Sequence[float]],
    tier_limits: Mapping[str, int],
) -> tuple[dict[str, TierBreakeven], list[float]]:
    """Computes implied energy break-even ranges from Short/Long overhead & eval savings."""
    tier_breakeven: dict[str, TierBreakeven] = {}
    point_estimates: list[float] = []
    for tier in ("short", "long"):
        cg_ov = raw_overhead.get((tier, "cuda_graph"), ())
        eg_ov = raw_overhead.get((tier, "enforce_eager"), ())
        cg_ev = raw_eval.get((tier, "cuda_graph"), ())
        eg_ev = raw_eval.get((tier, "enforce_eager"), ())
        if not (cg_ov and eg_ov and cg_ev and eg_ev):
            continue
        ov_diff = welch_diff_ci95_stat(cg_ov, eg_ov)
        ev_save = welch_diff_ci95_stat(eg_ev, cg_ev)
        implied = (
            (ov_diff.delta / ev_save.delta)
            if (
                ov_diff.delta is not None
                and ev_save.delta is not None
                and ov_diff.delta > 0.0
                and ev_save.delta > 0.0
            )
            else None
        )
        ci_lo_s = ci_hi_s = None
        if (
            ov_diff.ci_lo is not None
            and ov_diff.ci_hi is not None
            and ev_save.ci_lo is not None
            and ev_save.ci_hi is not None
            and ov_diff.ci_lo > 0.0
            and ev_save.ci_lo > 0.0
            and ev_save.ci_hi > 0.0
        ):
            ci_lo_s = round(ov_diff.ci_lo / ev_save.ci_hi, 1)
            ci_hi_s = round(ov_diff.ci_hi / ev_save.ci_lo, 1)
        if implied is not None:
            point_estimates.append(implied)
        tier_breakeven[tier] = TierBreakeven(
            samples=tier_limits.get(tier),
            overhead_delta_j=ov_diff,
            eval_savings_j_per_sample=ev_save,
            implied_samples=round(implied, 1) if implied is not None else None,
            ci_low_samples=ci_lo_s,
            ci_high_samples=ci_hi_s,
        )
    return tier_breakeven, point_estimates


def _compute_linear_two_point_breakeven(
    raw_total_j: Mapping[tuple[str, str], Sequence[float]],
    tier_limits: Mapping[str, int],
) -> float | None:
    if not (
        tier_limits.get("short")
        and tier_limits.get("long")
        and tier_limits["long"] > tier_limits["short"]
        and raw_total_j.get(("short", "cuda_graph"))
        and raw_total_j.get(("long", "cuda_graph"))
        and raw_total_j.get(("short", "enforce_eager"))
        and raw_total_j.get(("long", "enforce_eager"))
    ):
        return None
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
        return round((b_cg - b_eg) / (m_eg - m_cg), 1)
    return None


def _analyze_measured_breakeven(
    be_trials: Sequence[Mapping[str, Any]],
    stats_by_job: Mapping[str, Mapping[str, Any]],
) -> MeasuredBreakeven | None:
    if not be_trials:
        return None
    be_by_mode: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    be_block_order: dict[int, list[str]] = defaultdict(list)
    for idx, trial in enumerate(be_trials):
        mode = str(trial.get("serving_mode") or "").strip()
        if not mode:
            arm = str(trial.get("arm") or "")
            mode = "enforce_eager" if "eager" in arm else "cuda_graph"
        be_by_mode[mode].append(trial)
        blk = int(trial.get("block") or (idx // 2 + 1))
        be_block_order[blk].append(mode)

    be_cells: dict[str, PhaseEvalCell] = {}
    be_raw_whole: dict[str, tuple[float, ...]] = {}
    be_raw_eval: dict[str, tuple[float, ...]] = {}
    be_limit: int | None = None
    for mode in ("cuda_graph", "enforce_eager"):
        m_trials = be_by_mode.get(mode, [])
        if not m_trials:
            continue
        collected = collect_phase_eval_cell(
            m_trials, tier="breakeven", mode=mode, stats_by_job=stats_by_job
        )
        be_cells[mode] = collected.cell
        be_raw_whole[mode] = collected.whole_j_per_sample
        be_raw_eval[mode] = collected.eval_j_per_sample
        if collected.effective_limit is not None:
            be_limit = collected.effective_limit

    first_modes = [be_block_order[b][0] for b in sorted(be_block_order) if be_block_order[b]]
    be_alternated = len(first_modes) >= 2 and all(
        a != b for a, b in itertools.pairwise(first_modes)
    )
    be_whole_c = _contrast_lists(
        be_raw_whole.get("cuda_graph", ()), be_raw_whole.get("enforce_eager", ())
    )
    be_eval_c = _contrast_lists(
        be_raw_eval.get("cuda_graph", ()), be_raw_eval.get("enforce_eager", ())
    )
    return MeasuredBreakeven(
        samples=be_limit,
        n_blocks=len(be_block_order),
        n_cuda_graph=len(be_by_mode.get("cuda_graph", [])),
        n_enforce_eager=len(be_by_mode.get("enforce_eager", [])),
        order_alternated=be_alternated,
        cells=be_cells,
        whole_job=be_whole_c,
        eval_only=be_eval_c,
        cuda_graph_wins_whole_job=be_whole_c.ci_winner == "cuda_graph",
    )


def analyze_phase_eval(
    trials: Sequence[Mapping[str, Any]],
    *,
    stats_by_job: Mapping[str, Mapping[str, Any]],
) -> PhaseEvalResult:
    """Computes phase-attributed GPU time, J/sample, ranking inversion, and implied/measured break-even."""
    pe = [t for t in trials if _scenario_of(t) == "phase-eval"]
    grouped: dict[tuple[str, str], list[Mapping[str, Any]]] = defaultdict(list)
    for trial in pe:
        tier = str(trial.get("duration_tier") or "short")
        mode = str(trial.get("serving_mode") or "cuda_graph")
        grouped[(tier, mode)].append(trial)

    raw_whole: dict[tuple[str, str], tuple[float, ...]] = {}
    raw_eval: dict[tuple[str, str], tuple[float, ...]] = {}
    raw_overhead: dict[tuple[str, str], tuple[float, ...]] = {}
    raw_total_j: dict[tuple[str, str], tuple[float, ...]] = {}
    tier_limits: dict[str, int] = {}
    cells: list[PhaseEvalCell] = []

    for tier in ("short", "long"):
        for mode in ("cuda_graph", "enforce_eager"):
            cell_trials = grouped.get((tier, mode), [])
            if not cell_trials:
                continue
            collected = collect_phase_eval_cell(
                cell_trials, tier=tier, mode=mode, stats_by_job=stats_by_job
            )
            raw_whole[(tier, mode)] = collected.whole_j_per_sample
            raw_eval[(tier, mode)] = collected.eval_j_per_sample
            raw_overhead[(tier, mode)] = collected.overhead_j_vals
            raw_total_j[(tier, mode)] = collected.total_j_vals
            if collected.effective_limit is not None:
                tier_limits[tier] = collected.effective_limit
            cells.append(collected.cell)

    short_whole = _contrast_lists(
        raw_whole.get(("short", "cuda_graph"), ()), raw_whole.get(("short", "enforce_eager"), ())
    )
    short_eval = _contrast_lists(
        raw_eval.get(("short", "cuda_graph"), ()), raw_eval.get(("short", "enforce_eager"), ())
    )
    long_whole = _contrast_lists(
        raw_whole.get(("long", "cuda_graph"), ()), raw_whole.get(("long", "enforce_eager"), ())
    )
    long_eval = _contrast_lists(
        raw_eval.get(("long", "cuda_graph"), ()), raw_eval.get(("long", "enforce_eager"), ())
    )

    tier_breakeven, point_estimates = _compute_tier_breakeven(raw_overhead, raw_eval, tier_limits)
    linear_two_point = _compute_linear_two_point_breakeven(raw_total_j, tier_limits)

    be_trials = [
        t
        for t in trials
        if _scenario_of(t) == "breakeven"
        or (_scenario_of(t) == "phase-eval" and str(t.get("duration_tier") or "") == "breakeven")
    ]
    measured = _analyze_measured_breakeven(be_trials, stats_by_job)

    return PhaseEvalResult(
        cells=tuple(cells),
        rankings=PhaseEvalRankings(
            definition="within_tier_whole_job_vs_eval_only_welch_ci95_excludes_zero",
            short_whole_job=short_whole,
            short_eval_only=short_eval,
            long_whole_job=long_whole,
            long_eval_only=long_eval,
            short_ranking_inverted=_is_ranking_inverted(short_whole, short_eval),
            long_ranking_inverted=_is_ranking_inverted(long_whole, long_eval),
        ),
        breakeven=BreakevenAnalysis(
            tiers=tier_breakeven,
            predicted_low_samples=round(min(point_estimates)) if point_estimates else None,
            predicted_high_samples=round(max(point_estimates)) if point_estimates else None,
            linear_two_point_samples=linear_two_point,
            measured=measured,
        ),
    )
