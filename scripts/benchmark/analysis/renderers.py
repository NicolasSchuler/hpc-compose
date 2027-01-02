"""Markdown, LaTeX table, and paper macro renderers for benchmark campaign analysis.

Pure Python 3.11+ stdlib only. Accepts either frozen dataclass results from
`analysis.models` or legacy JSON-compatible mappings.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from .models import (
    LifecycleSummary,
    PhaseEvalResult,
    PortabilityResult,
    Table1Result,
    Table2Result,
)


def _as_mapping(obj: Any) -> Mapping[str, Any]:
    if hasattr(obj, "to_dict"):
        return obj.to_dict()
    return obj


def _fmt_mean_ci(
    stat: Mapping[str, Any],
    *,
    decimals: int = 1,
    suffix: str = "",
    signed: bool = False,
) -> str:
    if stat.get("mean") is None:
        return "—"
    sign = "+" if signed else ""
    mean_str = f"{float(stat['mean']):{sign}.{decimals}f}"
    kind = stat.get("interval_kind")
    if kind == "observed_range":
        lo = f"{float(stat['ci_lo']):{sign}.{decimals}f}"
        hi = f"{float(stat['ci_hi']):{sign}.{decimals}f}"
        return f"{mean_str} [{lo}..{hi}]{suffix}"
    hw = stat.get("half_width")
    if kind == "t_ci95" and hw is not None:
        return f"{mean_str} ± {float(hw):.{decimals}f}{suffix}"
    return f"{mean_str}{suffix}"


def _fmt_err_cell_latex(stat: Mapping[str, Any], *, decimals: int = 1) -> str:
    if stat.get("mean") is None:
        return "---"
    mean_str = f"{float(stat['mean']):+.{decimals}f}"
    kind = stat.get("interval_kind")
    hw = stat.get("half_width")
    if kind == "observed_range":
        lo = f"{float(stat['ci_lo']):+.{decimals}f}"
        hi = f"{float(stat['ci_hi']):+.{decimals}f}"
        core = f"{mean_str}\\,[{lo}..{hi}]"
    elif kind == "t_ci95" and hw is not None:
        core = f"{mean_str} \\pm {float(hw):.{decimals}f}"
    else:
        core = mean_str
    lmark = stat.get("warning_latex_marker") or ""
    if lmark:
        return f"${core}^{{{lmark}}}$"
    return f"${core}$"


def render_table1_markdown(t1: Table1Result | Mapping[str, Any]) -> str:
    """Renders Table 1 (perturbation, fidelity, and controller RPCs) as Markdown."""
    data = _as_mapping(t1)
    lines = [
        "| Arm | p99 Δ (%) (95% CI) | Steady Err (%) | Bursty Err (%) | Step RPCs |",
        "| :--- | :---: | :---: | :---: | :---: |",
    ]
    for row in data["rows"]:
        diff = row["p99_delta_pct"]
        if diff.get("delta") is not None and diff.get("half_width") is not None:
            p99_str = f"{diff['delta']:+.1f} ± {diff['half_width']:.1f}"
        elif diff.get("delta") is not None:
            p99_str = f"{diff['delta']:+.1f}"
        else:
            p99_str = "—"
        st = _fmt_mean_ci(
            row["steady_err_pct"],
            signed=True,
            suffix=str(row["steady_err_pct"].get("warning_marker") or ""),
        )
        bu = _fmt_mean_ci(
            row["bursty_err_pct"],
            signed=True,
            suffix=str(row["bursty_err_pct"].get("warning_marker") or ""),
        )
        lines.append(
            f"| `{row['arm']}` | {p99_str} | {st} | {bu} | {_fmt_mean_ci(row['sampler_step_rpcs'], decimals=0)} |"
        )
    notes = data.get("warning_notes") or {}
    if notes:
        parts = [f"{meta['symbol']} {meta['description']}" for meta in notes.values()]
        lines.extend(["", "Notes: " + " ".join(parts)])
    return "\n".join(lines) + "\n"


def render_table1_latex(t1: Table1Result | Mapping[str, Any]) -> str:
    """Renders Table 1 (perturbation, fidelity, and controller RPCs) as a LaTeX tabular."""
    data = _as_mapping(t1)
    lines = [
        r"\begin{tabular}{@{}lrrrr@{}}",
        r"\toprule",
        r"Arm & p99 $\Delta$ (\%) & Steady (\%) & Bursty (\%) & Step RPCs \\",
        r"\midrule",
    ]
    for row in data["rows"]:
        diff = row["p99_delta_pct"]
        if diff.get("delta") is not None and diff.get("half_width") is not None:
            p99_str = f"${diff['delta']:+.1f} \\pm {diff['half_width']:.1f}$"
        elif diff.get("delta") is not None:
            p99_str = f"${diff['delta']:+.1f}$"
        else:
            p99_str = "---"
        st = _fmt_err_cell_latex(row["steady_err_pct"])
        bu = _fmt_err_cell_latex(row["bursty_err_pct"])
        rp = _fmt_mean_ci(row["sampler_step_rpcs"], decimals=0).replace("±", r"$\pm$").replace("—", "---")
        arm_tex = str(row["arm"]).replace("_", r"\_")
        lines.append(f"\\texttt{{{arm_tex}}} & {p99_str} & {st} & {bu} & {rp} \\\\")
    lines.extend([r"\bottomrule", r"\end{tabular}"])
    return "\n".join(lines) + "\n"


def _fmt_triplet(rates: Mapping[str, str]) -> str:
    return f"{rates['bound_sound']} / {rates['disclosure_accurate']} / {rates['gated_excluded']}"


def render_table2_markdown(t2: Table2Result | Mapping[str, Any]) -> str:
    """Renders Table 2 (validity, portability, and provenance/redaction audits) as Markdown."""
    data = _as_mapping(t2)
    lines = [
        "### Group A — Fault-Time Measurement Validity (Bound / Disclosure / Pipeline-Gated)",
        "",
        "| Scenario | Tier | n | Naive (B/D/G) | Careful (B/D/G) | `hpc-compose` (B/D/G) |",
        "| :--- | :--- | :---: | :---: | :---: | :---: |",
    ]
    for row in data["group_a"]:
        lines.append(
            f"| {row['scenario']} | {row['tier']} | {row['n']} | {_fmt_triplet(row['naive'])} | "
            f"{_fmt_triplet(row['careful'])} | {_fmt_triplet(row['hpc_compose'])} |"
        )
    port = data.get("portability")
    if isinstance(port, Mapping) and port.get("summary_text"):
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
    if data["group_c"]:
        lines.extend(
            [
                "",
                "### Audits — Provenance & Redaction Verification",
                "",
                "| Verification Check | Result |",
                "| :--- | :--- |",
            ]
        )
        for check in data["group_c"]:
            lines.append(f"| {check['check']} | {check['result']} |")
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


def render_table2_latex(t2: Table2Result | Mapping[str, Any]) -> str:
    """Renders Table 2 (validity, portability, and provenance/redaction audits) as LaTeX."""
    data = _as_mapping(t2)
    lines = [
        r"\begin{tabular}{@{}llcccc@{}}",
        r"\toprule",
        r"Scenario / Check & Tier & $n$ & Naive (B/D/G) & Careful (B/D/G) & \texttt{hpc-compose} (B/D/G) \\",
        r"\midrule",
    ]
    for row in data["group_a"]:
        scenario_tex = re.sub(r"(\d)-(\d)", r"\1--\2", _tex_escape(row["scenario"]))
        lines.append(
            f"{scenario_tex} & {_tex_escape(row['tier'])} & {row['n']} & "
            f"{_tex_escape(_fmt_triplet(row['naive']))} & {_tex_escape(_fmt_triplet(row['careful']))} & "
            f"{_tex_escape(_fmt_triplet(row['hpc_compose']))} \\\\"
        )
    port = data.get("portability")
    if isinstance(port, Mapping) and port.get("summary_text"):
        lines.append(r"\midrule")
        port_scenario_tex = _tex_escape(str(port["scenario"])).replace(" - ", " $-$ ")
        lines.append(
            f"{port_scenario_tex} & {_tex_escape(port['tier'])} & {_tex_escape(str(port['n_label']))} & "
            f"\\multicolumn{{3}}{{l}}{{{_tex_escape(str(port['summary_text']))}}} \\\\"
        )
    if data["group_c"]:
        lines.append(r"\midrule")
        for check in data["group_c"]:
            lines.append(
                f"{_tex_escape(check['check'])} & audit & \\multicolumn{{4}}{{l}}{{{_tex_escape(check['result'])}}} \\\\"
            )
    lines.extend([r"\bottomrule", r"\end{tabular}"])
    return "\n".join(lines) + "\n"


def _render_phase_eval_macros(pe: Mapping[str, Any], lines: list[str]) -> None:
    rankings = pe.get("rankings") or {}
    lines.append(
        f"\\newcommand{{\\shortTierRankingInverted}}{{{'true' if rankings.get('short_ranking_inverted') else 'false'}}}"
    )
    lines.append(
        f"\\newcommand{{\\longTierRankingInverted}}{{{'true' if rankings.get('long_ranking_inverted') else 'false'}}}"
    )
    for cell in pe.get("cells") or []:
        prefix = (
            f"phaseEval{cell['duration_tier'].capitalize()}"
            f"{''.join(p.capitalize() for p in cell['serving_mode'].split('_'))}"
        )
        wj = cell["whole_job_j_per_sample"].get("mean")
        ej = cell["eval_only_j_per_sample"].get("mean")
        ml = cell["phases_s"]["model_load"].get("mean")
        if wj is not None:
            lines.append(f"\\newcommand{{\\{prefix}WholeJPerSample}}{{{wj:.1f}}}")
        if ej is not None:
            lines.append(f"\\newcommand{{\\{prefix}EvalJPerSample}}{{{ej:.1f}}}")
        if ml is not None:
            lines.append(f"\\newcommand{{\\{prefix}ModelLoadS}}{{{ml:.1f}}}")


def _render_breakeven_macros(be: Mapping[str, Any], lines: list[str]) -> None:
    if be.get("predicted_low_samples") is not None:
        lines.append(f"\\newcommand{{\\breakevenPredictedLowSamples}}{{{int(be['predicted_low_samples'])}}}")
    if be.get("predicted_high_samples") is not None:
        lines.append(f"\\newcommand{{\\breakevenPredictedHighSamples}}{{{int(be['predicted_high_samples'])}}}")
    measured_be = be.get("measured")
    if not isinstance(measured_be, Mapping):
        return
    if measured_be.get("samples") is not None:
        lines.append(f"\\newcommand{{\\breakevenMeasuredSamples}}{{{int(measured_be['samples'])}}}")
    if measured_be.get("n_blocks") is not None:
        lines.append(f"\\newcommand{{\\breakevenMeasuredBlocks}}{{{int(measured_be['n_blocks'])}}}")
    m_cells = measured_be.get("cells") or {}
    for mode, label in (("cuda_graph", "CudaGraph"), ("enforce_eager", "EnforceEager")):
        cell = m_cells.get(mode) or {}
        wj = (cell.get("whole_job_j_per_sample") or {}).get("mean")
        ej = (cell.get("eval_only_j_per_sample") or {}).get("mean")
        if wj is not None:
            lines.append(f"\\newcommand{{\\breakevenMeasured{label}WholeJPerSample}}{{{wj:.1f}}}")
        if ej is not None:
            lines.append(f"\\newcommand{{\\breakevenMeasured{label}EvalJPerSample}}{{{ej:.1f}}}")
    w_diff = (measured_be.get("whole_job") or {}).get("diff") or {}
    if w_diff.get("delta") is not None:
        lines.append(
            f"\\newcommand{{\\breakevenMeasuredWholeDeltaJPerSample}}{{{float(w_diff['delta']):+.1f}}}"
        )
    w_win = (measured_be.get("whole_job") or {}).get("ci_winner")
    if w_win is not None:
        w_win_tex = {"cuda_graph": "CUDA-graph", "enforce_eager": "Eager"}.get(
            str(w_win), _tex_escape(str(w_win))
        )
        lines.append(f"\\newcommand{{\\breakevenMeasuredWholeWinner}}{{{w_win_tex}}}")


def _render_portability_macros(port: Mapping[str, Any], lines: list[str]) -> None:
    lines.append(f"\\newcommand{{\\portabilityBlocks}}{{{int(port['n_blocks'])}}}")
    py = port.get("pyxis") or {}
    ap = port.get("apptainer") or {}
    dl = port.get("deltas") or {}
    mean_fields = (
        ("portabilityPyxisModelLoadS", py, "model_load_s", ".1f"),
        ("portabilityApptainerModelLoadS", ap, "model_load_s", ".1f"),
        ("portabilityModelLoadDeltaS", dl, "model_load_s", "+.1f"),
        ("portabilityPyxisModelLoadJ", py, "model_load_j", ".1f"),
        ("portabilityApptainerModelLoadJ", ap, "model_load_j", ".1f"),
        ("portabilityModelLoadDeltaJ", dl, "model_load_j", "+.1f"),
        ("portabilityPyxisEvalS", py, "eval_s", ".1f"),
        ("portabilityApptainerEvalS", ap, "eval_s", ".1f"),
        ("portabilityEvalDeltaS", dl, "eval_s", "+.1f"),
        ("portabilityPyxisEvalJ", py, "eval_j", ".1f"),
        ("portabilityApptainerEvalJ", ap, "eval_j", ".1f"),
        ("portabilityEvalDeltaJ", dl, "eval_j", "+.1f"),
    )
    for macro, section, key, fmt in mean_fields:
        sub = section.get(key) or {}
        val = sub.get("delta") if section is dl else sub.get("mean")
        if val is not None:
            lines.append(f"\\newcommand{{\\{macro}}}{{{float(val):{fmt}}}}")
    if dl.get("eval_j_pct") is not None:
        lines.append(f"\\newcommand{{\\portabilityEvalDeltaPct}}{{{float(dl['eval_j_pct']):+.1f}}}")


def _render_lifecycle_macros(lc: Mapping[str, Any], lines: list[str]) -> None:
    if lc.get("drills_passed") is not None:
        lines.append(f"\\newcommand{{\\devclusterDrillsPassed}}{{{int(lc['drills_passed'])}}}")
    if lc.get("drills_total") is not None:
        lines.append(f"\\newcommand{{\\devclusterDrillsTotal}}{{{int(lc['drills_total'])}}}")
    if lc.get("reps") is not None:
        lines.append(f"\\newcommand{{\\devclusterDrillsReps}}{{{int(lc['reps'])}}}")


def render_paper_macros(
    t1: Table1Result | Mapping[str, Any],
    t2: Table2Result | Mapping[str, Any],
    pe: PhaseEvalResult | Mapping[str, Any],
    *,
    portability: PortabilityResult | Mapping[str, Any] | None = None,
    lifecycle_summary: LifecycleSummary | Mapping[str, Any] | None = None,
) -> str:
    """Emits deterministic LaTeX macros for direct `\\input{generated/paper_macros.tex}`."""
    t1_map = _as_mapping(t1)
    t2_map = _as_mapping(t2)
    pe_map = _as_mapping(pe)

    lines = ["% Auto-generated by scripts/benchmark/analyze_campaign.py — do not hand-edit."]
    lines.append(f"\\newcommand{{\\perturbationEquivMarginPct}}{{{t1_map['equiv_margin_pct']:.1f}}}")
    _render_phase_eval_macros(pe_map, lines)
    _render_breakeven_macros(pe_map.get("breakeven") or {}, lines)

    port = _as_mapping(portability) if portability is not None else t2_map.get("portability")
    if isinstance(port, Mapping):
        _render_portability_macros(port, lines)

    lc = (
        _as_mapping(lifecycle_summary)
        if lifecycle_summary is not None
        else t2_map.get("devcluster_lifecycle")
    )
    if isinstance(lc, Mapping):
        _render_lifecycle_macros(lc, lines)

    return "\n".join(lines) + "\n"
