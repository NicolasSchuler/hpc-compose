"""Scenario-level benchmark analyzers for perturbation, fidelity, portability, blackouts, and phase-eval.

Pure Python 3.11+ stdlib only (plus sibling `eval_baselines`).
"""

from __future__ import annotations

import datetime as dt
import itertools
import json
import sys
from collections import defaultdict
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .loaders import assess_job_sampling_adequacy
from .models import (
    AdequacyAssessment,
    AdequacyCellSummary,
    AnalysisInputs,
    AuditCheckRow,
    BlackoutRow,
    FidelityStat,
    MethodRates,
    PortabilityBackendSummary,
    PortabilityDeltas,
    PortabilityResult,
    Table1Result,
    Table1Row,
    Table2Result,
    UndersampledRow,
    WarningNote,
    WelchDiffCI,
)
from .phase_eval import analyze_phase_eval, collect_phase_eval_cell
from .stats import mean_ci95_stat, welch_diff_ci95_stat

SCRIPTS_DIR = Path(__file__).resolve().parents[2]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_baselines  # noqa: E402  # standalone scripts directory added to sys.path above


def scenario_of(trial: Mapping[str, Any]) -> str:
    """Returns the normalized scenario name for a campaign manifest trial."""
    return str(trial.get("scenario") or "")


def is_clean_undersampled_trial(trial: Mapping[str, Any]) -> bool:
    """Returns True for clean (non-blackout) metered trials with coarse >=30s sampling."""
    return (
        scenario_of(trial) != "blackout"
        and trial.get("metrics_enabled", True) is not False
        and int(trial.get("interval_s") or 0) >= 30
    )


def _manual_fidelity_window_bounds(
    trial: Mapping[str, Any],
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


def _collect_perturbation_metrics(
    pert_trials: Sequence[Mapping[str, Any]],
    truth_dir: Path | None,
) -> tuple[
    dict[str, list[float]],
    dict[str, list[float]],
    dict[str, list[float]],
    dict[str, list[float]],
    int,
]:
    p99_by_arm: dict[str, list[float]] = defaultdict(list)
    step_rpcs_by_arm: dict[str, list[float]] = defaultdict(list)
    net_rpcs_by_arm: dict[str, list[float]] = defaultdict(list)
    cadence_by_arm: dict[str, list[float]] = defaultdict(list)
    sdiag_resets_skipped = 0

    for trial in pert_trials:
        arm = str(trial["arm"])
        p99 = trial.get("latency_p99_ms")
        if p99 is None and truth_dir is not None and trial.get("truth_subdir"):
            sub = truth_dir / str(trial["truth_subdir"])
            for cand in (sub / "results" / "latency_summary.json", sub / "latency_summary.json"):
                if cand.is_file():
                    p99 = json.loads(cand.read_text(encoding="utf-8")).get("latency_p99_ms")
                    break
        if p99 is not None:
            p99_by_arm[arm].append(float(p99))

        sdiag = trial.get("sdiag_delta")
        if sdiag is None and truth_dir is not None and trial.get("truth_subdir"):
            sd_file = truth_dir / str(trial["truth_subdir"]) / "sdiag_delta.json"
            if sd_file.is_file():
                sdiag = json.loads(sd_file.read_text(encoding="utf-8"))
        if isinstance(sdiag, Mapping):
            if sdiag.get("counter_reset_detected"):
                sdiag_resets_skipped += 1
            else:
                step_delta = sdiag.get("sampler_step_rpcs_delta")
                if step_delta is None and (
                    sdiag.get("step_info_delta") is not None
                    or sdiag.get("step_create_delta") is not None
                ):
                    step_delta = float(sdiag.get("step_info_delta") or 0) + float(
                        sdiag.get("step_create_delta") or 0
                    )
                if step_delta is not None:
                    step_rpcs_by_arm[arm].append(float(step_delta))
                net_delta = sdiag.get("net_rpc_count_delta")
                if net_delta is None:
                    net_delta = sdiag.get("total_rpc_count_delta")
                if net_delta is not None:
                    net_rpcs_by_arm[arm].append(float(net_delta))

        if trial.get("measured_interval_mean_s") is not None:
            cadence_by_arm[arm].append(float(trial["measured_interval_mean_s"]))

    return p99_by_arm, step_rpcs_by_arm, net_rpcs_by_arm, cadence_by_arm, sdiag_resets_skipped


def _compute_manual_fidelity_error(
    trial: Mapping[str, Any],
    truth_dir: Path | None,
) -> float | None:
    """Computes exact [s0, s1] manual_loop fidelity error from manual.csv vs nvml_ref.jsonl.

    Strictly clips samples to [win_start, win_end] rather than using padded baseline summaries.
    """
    if truth_dir is None or not trial.get("truth_subdir"):
        return None
    sub = truth_dir / str(trial["truth_subdir"])
    manual_csv = sub / "manual.csv"
    nvml_file = sub / "nvml_ref.jsonl"
    if not (manual_csv.is_file() and nvml_file.is_file() and manual_csv.stat().st_size > 0):
        return None
    samples = eval_baselines.load_nvidia_smi_csv(manual_csv, naive_tz=dt.UTC)
    win_start, win_end = _manual_fidelity_window_bounds(trial, sub)
    if win_start is not None and win_end is not None:
        clipped = [sample for sample in samples if win_start <= sample.ts <= win_end]
    else:
        clipped = list(samples)
    if len(clipped) < 2:
        return None
    s0 = min(sample.ts for sample in clipped)
    s1 = max(sample.ts for sample in clipped)
    man_e = eval_baselines.analyze_manual_naive(clipped).get("energy_j")
    ref_e = eval_baselines.nvml_ref_summary(nvml_file, start_s=s0, end_s=s1).get("energy_j")
    if man_e is None or ref_e is None or float(ref_e) <= 0.0:
        return None
    return 100.0 * (float(man_e) - float(ref_e)) / float(ref_e)


def _summarize_adequacy_cell(
    records: Sequence[AdequacyAssessment],
) -> AdequacyCellSummary | None:
    warned_recs = [rec for rec in records if rec.warned]
    if not warned_recs:
        return None
    kinds = [rec.kind for rec in warned_recs]
    if "low_sample" in kinds:
        kind, marker, latex_marker = "low_sample", "†", r"\dagger"
    else:
        kind, marker, latex_marker = "rapid_swing", "‡", r"\ddagger"
    return AdequacyCellSummary(
        warning_kind=kind,
        warning_marker=marker,
        warning_latex_marker=latex_marker,
        warned_count=len(warned_recs),
        total_count=len(records),
        adequacy_sources=tuple(sorted({rec.source for rec in warned_recs})),
    )


def _manual_mode_stat(
    mode: str,
    manual_block_errs: Mapping[str, Mapping[Any, list[float]]],
    manual_trial_errs: Mapping[str, list[float]],
) -> FidelityStat:
    blocks = manual_block_errs.get(mode) or {}
    if not blocks:
        return FidelityStat(stat=mean_ci95_stat([]))
    sorted_keys = sorted(blocks, key=lambda k: (0, int(k)) if isinstance(k, int) else (1, str(k)))
    block_means = [sum(blocks[k]) / len(blocks[k]) for k in sorted_keys]
    return FidelityStat(
        stat=mean_ci95_stat(block_means),
        n_blocks=len(sorted_keys),
        n_trials=len(manual_trial_errs.get(mode) or []),
    )


def analyze_perturbation_and_fidelity(
    trials: Sequence[Mapping[str, Any]],
    inputs: AnalysisInputs,
) -> Table1Result:
    """Computes Table 1 rows: observer perturbation, energy fidelity, cadence, and controller RPCs."""
    pert = [t for t in trials if scenario_of(t) == "perturbation"]
    fid = [t for t in trials if scenario_of(t) == "fidelity"]

    p99_by_arm, step_rpcs_by_arm, net_rpcs_by_arm, cadence_by_arm, sdiag_resets_skipped = (
        _collect_perturbation_metrics(pert, inputs.truth_dir)
    )
    off_p99 = p99_by_arm.get("off", [])
    off_mean = (sum(off_p99) / len(off_p99)) if off_p99 else None

    fidelity_err: dict[tuple[str, str], list[float]] = defaultdict(list)
    fidelity_adequacy: dict[tuple[str, str], list[AdequacyAssessment]] = defaultdict(list)
    manual_block_errs: dict[str, dict[Any, list[float]]] = defaultdict(lambda: defaultdict(list))
    manual_trial_errs: dict[str, list[float]] = defaultdict(list)
    stats_text_cache: dict[str, str] = {}

    for idx, trial in enumerate(fid):
        iv = f"{trial['interval_s']}s"
        mode = str(trial.get("load_mode") or "steady")
        if trial.get("measured_interval_mean_s") is not None:
            cadence_by_arm[iv].append(float(trial["measured_interval_mean_s"]))
        job_id = str(trial.get("job_id") or "")
        stats = inputs.stats_by_job.get(job_id)
        err_pct = trial.get("energy_err_pct")
        if err_pct is None:
            hpc_j = (stats or {}).get("summary", {}).get("gpu_energy_joules")
            nvml_j = trial.get("nvml_energy_j")
            if nvml_j is None and inputs.truth_dir is not None and trial.get("truth_subdir"):
                nvml_file = inputs.truth_dir / str(trial["truth_subdir"]) / "nvml_ref.jsonl"
                if nvml_file.is_file():
                    nvml_j = eval_baselines.nvml_ref_summary(
                        nvml_file,
                        start_s=trial.get("gpu_window_start_s"),
                        end_s=trial.get("gpu_window_end_s"),
                    ).get("energy_j")
            if hpc_j is not None and nvml_j is not None and float(nvml_j) > 0.0:
                err_pct = 100.0 * (float(hpc_j) - float(nvml_j)) / float(nvml_j)
        if err_pct is not None:
            fidelity_err[(iv, mode)].append(float(err_pct))

        if stats is not None or inputs.archive_root is not None:
            fidelity_adequacy[(iv, mode)].append(
                assess_job_sampling_adequacy(
                    job_id,
                    stats,
                    trial=trial,
                    archive_root=inputs.archive_root,
                    hpc_bin=inputs.hpc_bin,
                    text_cache=stats_text_cache,
                )
            )

        m_err = _compute_manual_fidelity_error(trial, inputs.truth_dir)
        if m_err is not None:
            blk_key = trial.get("block") if trial.get("block") is not None else f"trial-{idx}"
            manual_block_errs[mode][blk_key].append(m_err)
            manual_trial_errs[mode].append(m_err)

    arm_order = [
        arm
        for arm in ("off", "manual_loop", "30s", "5s", "2s", "1s")
        if arm in p99_by_arm
        or any(k[0] == arm for k in fidelity_err)
        or (arm == "manual_loop" and (manual_trial_errs.get("steady") or manual_trial_errs.get("bursty")))
    ]
    used_markers: set[str] = set()
    rows: list[Table1Row] = []

    for arm in arm_order:
        p99_vals = p99_by_arm.get(arm, [])
        if arm == "off":
            p99_delta_pct = WelchDiffCI(
                delta=0.0,
                ci_lo=0.0,
                ci_hi=0.0,
                half_width=0.0,
                hedges_g=0.0,
                equivalent=True,
                equiv_test="baseline_reference",
                include_equiv_test=True,
            )
        elif off_mean and off_mean > 0.0 and p99_vals:
            rel_treat = [100.0 * (v - off_mean) / off_mean for v in p99_vals]
            rel_base = [100.0 * (v - off_mean) / off_mean for v in off_p99]
            p99_delta_pct = welch_diff_ci95_stat(
                rel_treat, rel_base, equiv_margin=inputs.equiv_margin_pct
            )
        else:
            p99_delta_pct = WelchDiffCI(
                delta=None,
                ci_lo=None,
                ci_hi=None,
                half_width=None,
                equivalent=None,
                include_hedges_g=False,
            )

        p99_delta_ms = (
            welch_diff_ci95_stat(p99_vals, off_p99)
            if (arm != "off" and p99_vals and off_p99)
            else None
        )
        if arm == "manual_loop":
            steady_stat = _manual_mode_stat("steady", manual_block_errs, manual_trial_errs)
            bursty_stat = _manual_mode_stat("bursty", manual_block_errs, manual_trial_errs)
        else:
            steady_mean = mean_ci95_stat(fidelity_err.get((arm, "steady"), []))
            bursty_mean = mean_ci95_stat(fidelity_err.get((arm, "bursty"), []))
            st_adq = _summarize_adequacy_cell(fidelity_adequacy.get((arm, "steady"), []))
            if st_adq is not None and steady_mean.mean is not None:
                used_markers.add(st_adq.warning_kind)
            else:
                st_adq = None
            bu_adq = _summarize_adequacy_cell(fidelity_adequacy.get((arm, "bursty"), []))
            if bu_adq is not None and bursty_mean.mean is not None:
                used_markers.add(bu_adq.warning_kind)
            else:
                bu_adq = None
            steady_stat = FidelityStat(stat=steady_mean, adequacy=st_adq)
            bursty_stat = FidelityStat(stat=bursty_mean, adequacy=bu_adq)

        rows.append(
            Table1Row(
                arm=arm,
                n_perturbation=len(p99_vals),
                p99_ms=mean_ci95_stat(p99_vals),
                p99_delta_ms=p99_delta_ms,
                p99_delta_pct=p99_delta_pct,
                steady_err_pct=steady_stat,
                bursty_err_pct=bursty_stat,
                measured_interval_s=mean_ci95_stat(cadence_by_arm.get(arm, [])),
                sampler_step_rpcs=mean_ci95_stat(step_rpcs_by_arm.get(arm, [])),
                net_total_rpcs=mean_ci95_stat(net_rpcs_by_arm.get(arm, [])),
            )
        )

    warning_notes: dict[str, WarningNote] = {}
    if "low_sample" in used_markers:
        warning_notes["dagger"] = WarningNote(
            symbol="†",
            latex=r"\dagger",
            kind="low_sample",
            description="Flagged undersampled (<=10 samples; energy comparison blocked by hpc-compose).",
        )
    if "rapid_swing" in used_markers:
        warning_notes["ddagger"] = WarningNote(
            symbol="‡",
            latex=r"\ddagger",
            kind="rapid_swing",
            description="Flagged rapid-swing bursty aliasing warning (>=6 reversals, rate >=35%, interval >1s); recommend 1s.",
        )

    return Table1Result(
        equiv_margin_pct=inputs.equiv_margin_pct,
        equiv_test="tost_alpha_0.025_via_95pct_ci",
        sdiag_resets_skipped=sdiag_resets_skipped,
        warning_notes=warning_notes,
        rows=tuple(rows),
    )


def analyze_portability(
    trials: Sequence[Mapping[str, Any]],
    *,
    stats_by_job: Mapping[str, Mapping[str, Any]],
) -> PortabilityResult | None:
    """Computes Pyxis vs. Apptainer startup (`model_load`) vs. `eval` duration & energy deltas."""
    port_trials = [t for t in trials if scenario_of(t) == "portability"]
    if not port_trials:
        return None

    by_backend: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    block_order: dict[int, list[str]] = defaultdict(list)

    for idx, trial in enumerate(port_trials):
        backend = str(trial.get("backend") or trial.get("arm") or "").strip().lower()
        if not backend:
            continue
        blk = int(trial.get("block") or (idx // 2 + 1))
        block_order[blk].append(backend)
        job_id = str(trial.get("job_id") or "")
        stats = stats_by_job.get(job_id) or {}
        summary = stats.get("summary") or {}
        phase_rows = (stats.get("phases") or {}).get("phases") or []

        ml_s = ml_j = ev_s = ev_j = 0.0
        has_ml = has_ev = False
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

    ml_s_diff = welch_diff_ci95_stat(pyxis["model_load_s"], apptainer["model_load_s"])
    ml_j_diff = welch_diff_ci95_stat(pyxis["model_load_j"], apptainer["model_load_j"])
    ev_s_diff = welch_diff_ci95_stat(pyxis["eval_s"], apptainer["eval_s"])
    ev_j_diff = welch_diff_ci95_stat(pyxis["eval_j"], apptainer["eval_j"])
    wall_s_diff = welch_diff_ci95_stat(pyxis["wall_s"], apptainer["wall_s"])
    tot_j_diff = welch_diff_ci95_stat(pyxis["total_j"], apptainer["total_j"])

    app_ev_j_mean = mean_ci95_stat(apptainer["eval_j"]).mean
    ev_j_delta_pct = (
        round(100.0 * float(ev_j_diff.delta) / float(app_ev_j_mean), 2)
        if ev_j_diff.delta is not None and app_ev_j_mean and float(app_ev_j_mean) > 0.0
        else None
    )
    app_ml_j_mean = mean_ci95_stat(apptainer["model_load_j"]).mean
    ml_j_delta_pct = (
        round(100.0 * float(ml_j_diff.delta) / float(app_ml_j_mean), 2)
        if ml_j_diff.delta is not None and app_ml_j_mean and float(app_ml_j_mean) > 0.0
        else None
    )

    n_pyxis = len(pyxis["model_load_s"] or pyxis["wall_s"])
    n_apptainer = len(apptainer["model_load_s"] or apptainer["wall_s"])
    n_blocks = len(sorted_blocks)
    n_label = f"{n_blocks}x2" if n_pyxis == n_apptainer == n_blocks else f"{n_pyxis}+{n_apptainer}"

    summary_parts: list[str] = []
    if ml_s_diff.delta is not None and ml_j_diff.delta is not None:
        summary_parts.append(f"model_load: {ml_s_diff.delta:+.1f} s ({ml_j_diff.delta:+.0f} J)")
    if ev_s_diff.delta is not None and ev_j_diff.delta is not None:
        pct_str = f", {ev_j_delta_pct:+.1f}%" if ev_j_delta_pct is not None else ""
        summary_parts.append(f"eval: {ev_s_diff.delta:+.1f} s ({ev_j_diff.delta:+.0f} J{pct_str})")

    return PortabilityResult(
        scenario="Pyxis vs. Apptainer (Pyxis - Apptainer)",
        tier="replay, real RTX 4090",
        n_blocks=n_blocks,
        n_pyxis=n_pyxis,
        n_apptainer=n_apptainer,
        n_label=n_label,
        order_alternated=order_alternated,
        delta_direction="pyxis_minus_apptainer",
        pyxis=PortabilityBackendSummary(
            model_load_s=mean_ci95_stat(pyxis["model_load_s"]),
            model_load_j=mean_ci95_stat(pyxis["model_load_j"]),
            eval_s=mean_ci95_stat(pyxis["eval_s"]),
            eval_j=mean_ci95_stat(pyxis["eval_j"]),
            wall_s=mean_ci95_stat(pyxis["wall_s"]),
            total_j=mean_ci95_stat(pyxis["total_j"]),
        ),
        apptainer=PortabilityBackendSummary(
            model_load_s=mean_ci95_stat(apptainer["model_load_s"]),
            model_load_j=mean_ci95_stat(apptainer["model_load_j"]),
            eval_s=mean_ci95_stat(apptainer["eval_s"]),
            eval_j=mean_ci95_stat(apptainer["eval_j"]),
            wall_s=mean_ci95_stat(apptainer["wall_s"]),
            total_j=mean_ci95_stat(apptainer["total_j"]),
        ),
        deltas=PortabilityDeltas(
            model_load_s=ml_s_diff,
            model_load_j=ml_j_diff,
            model_load_j_pct=ml_j_delta_pct,
            eval_s=ev_s_diff,
            eval_j=ev_j_diff,
            eval_j_pct=ev_j_delta_pct,
            wall_s=wall_s_diff,
            total_j=tot_j_diff,
        ),
        summary_text="; ".join(summary_parts),
    )


def _rate(scores: Sequence[Mapping[str, Any]], key: str) -> str:
    if not scores or all(s.get(key) is None for s in scores):
        return "—"
    return f"{sum(1 for s in scores if s.get(key))}/{len(scores)}"


def _method_rates(scores: Sequence[Mapping[str, Any]]) -> MethodRates:
    return MethodRates(
        all_passed=_rate(scores, "all_passed"),
        bound_sound=_rate(scores, "bound_sound"),
        disclosure_accurate=_rate(scores, "disclosure_accurate"),
        gated_excluded=_rate(scores, "gated_excluded"),
    )


def _analyze_undersampled_row(
    undersampled_trials: Sequence[Mapping[str, Any]],
    inputs: AnalysisInputs,
    inclusions: Mapping[str, Mapping[str, Any]],
    stats_text_cache: dict[str, str],
) -> UndersampledRow:
    per_job_models = inputs.undersampled_diff_models or {}
    fallback_model = inputs.undersampled_diff_model or {}

    u_scores_naive: list[dict[str, Any]] = []
    u_scores_careful: list[dict[str, Any]] = []
    u_scores_hpc: list[dict[str, Any]] = []
    sample_counts: list[int] = []
    cov_ratios: list[float] = []
    stats_warned_count = 0
    diff_blocked_count = 0
    diff_checked_count = 0

    for trial in undersampled_trials:
        job_id = str(trial.get("job_id") or "")
        stats = inputs.stats_by_job.get(job_id) or {}
        summary = stats.get("summary") or {}
        adequacy = assess_job_sampling_adequacy(
            job_id,
            stats,
            trial=trial,
            archive_root=inputs.archive_root,
            hpc_bin=inputs.hpc_bin,
            text_cache=stats_text_cache,
        )
        if adequacy.sample_count is not None:
            sample_counts.append(int(adequacy.sample_count))

        cov = eval_baselines.reported_coverage_ratio(
            {
                "coverage_ratio": summary.get("coverage_ratio"),
                "observed_s": summary.get("observed_seconds"),
                "uncovered_s": summary.get("uncovered_seconds"),
            }
        )
        if cov is not None:
            cov_ratios.append(cov)
        careful_gated = bool(
            eval_baselines.careful_manual_excluded(
                {
                    "coverage_ratio": cov,
                    "observed_s": summary.get("observed_seconds"),
                    "uncovered_s": summary.get("uncovered_seconds"),
                }
            )
        )

        job_model = per_job_models.get(job_id) or fallback_model
        if job_model:
            diff_checked_count += 1
        diff_inclusions: dict[str, Mapping[str, Any]] = {
            str(item["job_id"]): item
            for item in (job_model.get("run_inclusions") or [])
            if isinstance(item, Mapping) and item.get("job_id") is not None
        }
        diff_runs: dict[str, Mapping[str, Any]] = {
            str(item["job_id"]): item
            for item in (job_model.get("runs") or [])
            if isinstance(item, Mapping) and item.get("job_id") is not None
        }
        energy_agg_blocked = any(
            isinstance(agg, Mapping)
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
        diff_run_adq = diff_run.get("sampling_adequacy") if isinstance(diff_run, Mapping) else None
        diff_warned = isinstance(diff_run_adq, Mapping) and (
            str(diff_run_adq.get("tier") or "").lower() in ("coarse", "insufficient")
            or bool(diff_run_adq.get("warning"))
        )
        inc_blocked = isinstance(inc, Mapping) and (
            inc.get("included_by_default") is False
            or bool(inc.get("energy_excluded"))
            or bool(inc.get("energy_blocked"))
            or bool(inc.get("sampling_blocked"))
        )
        job_in_diff = (not diff_inclusions) or (job_id in diff_inclusions)
        hpc_warned = adequacy.binary_warned or diff_warned
        hpc_blocked = inc_blocked or (energy_agg_blocked and job_in_diff) or adequacy.blocks_energy
        if hpc_warned:
            stats_warned_count += 1
        if hpc_blocked:
            diff_blocked_count += 1

        u_scores_naive.append(
            {"bound_sound": None, "disclosure_accurate": False, "gated_excluded": False, "all_passed": False}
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

    return UndersampledRow(
        scenario=u_label,
        tier="replay, real RTX 4090",
        n=len(undersampled_trials),
        naive=_method_rates(u_scores_naive),
        careful=_method_rates(u_scores_careful),
        hpc_compose=_method_rates(u_scores_hpc),
        stats_warned_count=stats_warned_count,
        diff_blocked_count=diff_blocked_count,
        diff_checked=diff_checked_count == len(undersampled_trials),
        diff_checked_count=diff_checked_count,
        mean_sample_count=round(sum(sample_counts) / len(sample_counts), 2) if sample_counts else None,
        mean_coverage_ratio=round(sum(cov_ratios) / len(cov_ratios), 4) if cov_ratios else None,
    )


def _load_blackout_truth_and_baselines(
    trial: Mapping[str, Any],
    truth_dir: Path | None,
) -> tuple[Any, Any, Any]:
    truth_j = trial.get("truth_energy_j")
    manual_naive = trial.get("manual_naive")
    manual_gap = trial.get("manual_gap_aware")
    if truth_dir is None or not trial.get("truth_subdir"):
        return truth_j, manual_naive, manual_gap

    t_truth_dir = truth_dir / str(trial["truth_subdir"])
    if truth_j is None:
        nvml_sum_path = t_truth_dir / "nvml_truth_summary.json"
        if nvml_sum_path.is_file():
            try:
                truth_j = json.loads(nvml_sum_path.read_text(encoding="utf-8")).get("energy_j")
            except (OSError, json.JSONDecodeError):
                pass
    mb_path = t_truth_dir / "manual_baselines.json"
    if (manual_naive is None or manual_gap is None) and mb_path.is_file():
        try:
            mb = json.loads(mb_path.read_text(encoding="utf-8"))
            if not isinstance(manual_naive, Mapping):
                manual_naive = (
                    mb.get("manual_naive")
                    if isinstance(mb.get("manual_naive"), Mapping)
                    else mb.get("naive")
                )
            if not isinstance(manual_gap, Mapping):
                manual_gap = (
                    mb.get("manual_gap_aware")
                    if isinstance(mb.get("manual_gap_aware"), Mapping)
                    else mb.get("gap_aware")
                )
        except (OSError, json.JSONDecodeError):
            pass
    return truth_j, manual_naive, manual_gap


def _analyze_blackout_gap(
    gap_s: int,
    gap_trials: Sequence[Mapping[str, Any]],
    inputs: AnalysisInputs,
    inclusions: Mapping[str, Mapping[str, Any]],
) -> BlackoutRow:
    scores_naive: list[dict[str, Any]] = []
    scores_careful: list[dict[str, Any]] = []
    scores_hpc: list[dict[str, Any]] = []
    skipped_count = 0

    for trial in gap_trials:
        job_id = str(trial.get("job_id") or "")
        stats = inputs.stats_by_job.get(job_id) or {}
        summary = stats.get("summary") or {}
        truth_j, manual_naive, manual_gap = _load_blackout_truth_and_baselines(
            trial, inputs.truth_dir
        )
        if truth_j is None:
            skipped_count += 1
            continue
        hpc_iv = float(trial.get("interval_s") or 5.0)
        manual_iv = float(trial.get("manual_expected_interval_s") or 1.0)
        inc = inclusions.get(job_id)
        excluded_by_pipeline = (not bool(inc.get("included_by_default"))) if isinstance(inc, Mapping) else None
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
                energy_tolerance_j=inputs.energy_tolerance_j,
                sampler_timeout_s=inputs.sampler_timeout_s,
                excluded_by_pipeline=excluded_by_pipeline,
            )
        )
        if isinstance(manual_naive, Mapping):
            scores_naive.append(
                eval_baselines.score_validity_rule(
                    truth_energy_j=float(truth_j),
                    reported=dict(manual_naive),
                    injected_gap_s=float(gap_s),
                    expected_interval_s=manual_iv,
                    energy_tolerance_j=inputs.energy_tolerance_j,
                    sampler_timeout_s=inputs.sampler_timeout_s,
                    excluded_by_pipeline=False,
                )
            )
        if isinstance(manual_gap, Mapping):
            manual_gap_dict = dict(manual_gap)
            scores_careful.append(
                eval_baselines.score_validity_rule(
                    truth_energy_j=float(truth_j),
                    reported=manual_gap_dict,
                    injected_gap_s=float(gap_s),
                    expected_interval_s=manual_iv,
                    energy_tolerance_j=inputs.energy_tolerance_j,
                    sampler_timeout_s=inputs.sampler_timeout_s,
                    excluded_by_pipeline=eval_baselines.careful_manual_excluded(manual_gap_dict),
                )
            )

    return BlackoutRow(
        scenario=f"RTX 4090 {gap_s}s load-transition blackout",
        tier="replay, real RTX 4090",
        n=len(scores_hpc),
        naive=_method_rates(scores_naive),
        careful=_method_rates(scores_careful),
        hpc_compose=_method_rates(scores_hpc),
        gate_observed_count=sum(1 for s in scores_hpc if s.get("gate_observed")),
        skipped_count=skipped_count,
    )


def _build_audit_rows(canary_audit: Mapping[str, Any] | None) -> tuple[AuditCheckRow, ...]:
    if canary_audit is None:
        return ()
    det = canary_audit.get("in_policy_detected", 0)
    inj = canary_audit.get("in_policy_injected", 0)
    bounds = canary_audit.get("documented_boundaries") or {}
    b_ok = int(bool(bounds.get("short_env_value_lt8_preserved"))) + int(
        bool(bounds.get("opt_in_include_artifacts_preserved"))
    )
    return (
        AuditCheckRow(
            check="1-byte bundle tamper",
            result="rejected" if canary_audit.get("one_byte_tamper_rejected") else "FAILED",
        ),
        AuditCheckRow(
            check="Single-field spec drift (`slurm.time`)",
            result="detected" if canary_audit.get("single_field_spec_drift_detected") else "FAILED",
        ),
        AuditCheckRow(
            check="RO-Crate 1.1 (Process Run Crate 0.5) + SHA256SUMS",
            result="valid" if canary_audit.get("ro_crate_valid") else "FAILED",
        ),
        AuditCheckRow(
            check="Redaction canaries (in-policy / boundaries)",
            result=f"{det}/{inj} caught; {b_ok}/2 documented boundaries verified",
        ),
    )


def analyze_blackout_and_integrity(
    trials: Sequence[Mapping[str, Any]],
    inputs: AnalysisInputs,
) -> Table2Result:
    """Computes Table 2: bare-metal RTX 4090 undersampling & blackout validity, portability, and audits."""
    inclusions = inputs.report_inclusions or {}
    group_a: list[UndersampledRow | BlackoutRow] = []
    stats_text_cache: dict[str, str] = {}

    undersampled_trials = [t for t in trials if is_clean_undersampled_trial(t)]
    if undersampled_trials:
        group_a.append(
            _analyze_undersampled_row(undersampled_trials, inputs, inclusions, stats_text_cache)
        )

    by_gap: dict[int, list[Mapping[str, Any]]] = defaultdict(list)
    for trial in trials:
        if scenario_of(trial) == "blackout":
            by_gap[int(trial.get("inject_blackout_s") or 0)].append(trial)
    for gap_s in sorted(by_gap):
        group_a.append(_analyze_blackout_gap(gap_s, by_gap[gap_s], inputs, inclusions))

    return Table2Result(
        group_a=tuple(group_a),
        portability=inputs.portability,
        group_c=_build_audit_rows(inputs.canary_audit),
        devcluster_lifecycle=inputs.lifecycle_summary,
    )


__all__ = [
    "analyze_blackout_and_integrity",
    "analyze_perturbation_and_fidelity",
    "analyze_phase_eval",
    "analyze_portability",
    "collect_phase_eval_cell",
    "is_clean_undersampled_trial",
    "scenario_of",
]
