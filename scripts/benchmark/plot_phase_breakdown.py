#!/usr/bin/env python3
"""Deterministic pure-Python 1-column SVG renderer for the phase-attributed GPU wall-time figure.

Reads `phase_breakdown_data.json` emitted by `analyze_campaign.py` and the checked-in Okabe-Ito
WCAG 2.1 AA tokens from `schema/design-tokens.json`, producing a byte-deterministic 1-column ACM
`sigconf` SVG showing:
  - Stacked GPU wall time (s) by declared phase (`model_load`, `warmup`, `eval` active, `eval`
    undeclared idle, `teardown`, `(unattributed)` with mandatory 45-degree hatch) for `CUDA-graph`
    vs. `--enforce-eager` across Short and Long evaluation runs.
  - Total Welch/Student-t 95% CI error whiskers above each bar.
  - Bottom callout strip contrasting whole-job vs. `eval`-only J/sample within each tier.
"""

from __future__ import annotations

import argparse
import html
import json
import math
from collections.abc import Sequence
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_TOKENS_PATH = REPO_ROOT / "schema" / "design-tokens.json"


def load_palette(tokens_path: Path = DEFAULT_TOKENS_PATH) -> dict[str, str]:
    tokens = json.loads(tokens_path.read_text(encoding="utf-8"))
    light = tokens["palettes"]["light"]
    neutrals = light["neutrals"]
    telem = light["telemetry"]
    series = tokens["comparison_series"]
    return {
        "bg": neutrals["surface_card"],
        "inset": neutrals["surface_inset"],
        "border": neutrals["border_hairline"],
        "text_primary": neutrals["text_primary"],
        "text_secondary": neutrals["text_secondary"],
        "text_muted": neutrals["text_muted"],
        "model_load": telem["declared_idle"],       # #A8DCCB
        "warmup": series[0]["light"],               # #0072B2
        "eval_active": telem["useful_compute"],     # #007A59
        "eval_undeclared_idle": telem["undeclared_idle"],  # #E69F00
        "teardown": neutrals["text_secondary"],     # #515154
        "unattributed_bg": telem["not_observed_bg"],       # #EBEBF0
        "unattributed_hatch": telem["not_observed_hatch"], # #6E6E73
        "energy_accent": telem["power_energy"],     # #AA3377
        "font_sans": "Inter, -apple-system, BlinkMacSystemFont, 'Helvetica Neue', Arial, sans-serif",
        "font_mono": "ui-monospace, 'SF Mono', 'DejaVu Sans Mono', monospace",
    }


def _nice_axis(val: float) -> tuple[float, int]:
    """Selects the tightest clean `(y_max, num_intervals)` pair so every tick is an exact round step."""
    target = max(val * 1.08, 10.0)
    best: tuple[float, int] | None = None
    for n_steps in (5, 4):
        raw_step = target / n_steps
        exp = math.floor(math.log10(raw_step))
        base = 10.0 ** exp
        for mult in (1.0, 2.0, 2.5, 5.0, 6.0, 8.0, 10.0):
            step = mult * base
            if step * n_steps >= target - 1e-9 and abs(step - round(step)) < 1e-6:
                cand = (step * n_steps, n_steps)
                if best is None or cand[0] < best[0] - 1e-9:
                    best = cand
                break
    return best if best is not None else (math.ceil(target / 4.0) * 4.0, 4)


def _short_winner_label(contrast: dict[str, Any] | None, cg_val: float, eg_val: float) -> str:
    if isinstance(contrast, dict) and contrast.get("ci_winner") is not None:
        w = contrast["ci_winner"]
        if w == "cuda_graph":
            return "CG"
        if w == "enforce_eager":
            return "Eager"
        return "tie"
    return "Eager" if eg_val < cg_val else "CG"


def render_phase_breakdown_svg(data: dict[str, Any], *, tokens_path: Path = DEFAULT_TOKENS_PATH) -> str:
    """Renders deterministic 1-column ACM SVG for phase-attributed GPU wall time and J/sample."""
    pal = load_palette(tokens_path)
    cells = data.get("cells") or []
    rankings = data.get("rankings") or {}
    cell_map = {(c["duration_tier"], c["serving_mode"]): c for c in cells}

    # Layout constants calibrated for ACM sigconf single-column (3.33 in -> 360 px viewBox).
    width = 360.0
    height = 286.0
    pad_l = 44.0
    pad_r = 12.0
    plot_top = 66.0
    plot_bottom = 198.0
    plot_h = plot_bottom - plot_top
    plot_w = width - pad_l - pad_r

    phase_order = [
        ("model_load", "model_load (decl. idle)", pal["model_load"]),
        ("warmup", "warmup", pal["warmup"]),
        ("eval_active", "eval (active)", pal["eval_active"]),
        ("eval_undeclared_idle", "eval (undecl. idle)", pal["eval_undeclared_idle"]),
        ("teardown", "teardown", pal["teardown"]),
        ("unattributed", "(unattributed)", "url(#unattr-hatch)"),
    ]

    bars_spec = [
        ("short", "cuda_graph", "CUDA-graph"),
        ("short", "enforce_eager", "Eager"),
        ("long", "cuda_graph", "CUDA-graph"),
        ("long", "enforce_eager", "Eager"),
    ]

    max_y_raw = 0.0
    sample_ns: set[int] = set()
    for tier, mode, _ in bars_spec:
        c = cell_map.get((tier, mode))
        if not c:
            continue
        if c.get("n"):
            sample_ns.add(int(c["n"]))
        tot = float((c.get("total_wall_s") or {}).get("mean") or 0.0)
        hw = float((c.get("total_wall_s") or {}).get("half_width") or 0.0)
        max_y_raw = max(max_y_raw, tot + hw)
    y_max, y_steps = _nice_axis(max_y_raw if max_y_raw > 0.0 else 100.0)

    def y_px(sec: float) -> float:
        return plot_bottom - (max(0.0, sec) / y_max) * plot_h

    n_tag = f"n={next(iter(sample_ns))}" if len(sample_ns) == 1 else "per-tier means"
    subtitle = f"Stacked phase means ± 95% CI ({n_tag}); RTX 4090 vLLM + lm_eval"

    bar_w = 46.0
    intra_gap = 12.0
    group_w = 2 * bar_w + intra_gap
    group_centers = [pad_l + plot_w * 0.26, pad_l + plot_w * 0.74]
    bar_xs = [
        group_centers[0] - group_w / 2.0,
        group_centers[0] - group_w / 2.0 + bar_w + intra_gap,
        group_centers[1] - group_w / 2.0,
        group_centers[1] - group_w / 2.0 + bar_w + intra_gap,
    ]

    out: list[str] = [
        (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{int(width)}" height="{int(height)}" '
            f'viewBox="0 0 {int(width)} {int(height)}" role="img" '
            f'aria-label="Phase-attributed GPU wall time and whole-job versus eval-only energy per sample">'
        ),
        "  <defs>",
        '    <pattern id="unattr-hatch" width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">',
        f'      <rect width="6" height="6" fill="{pal["unattributed_bg"]}"/>',
        f'      <line x1="0" y1="0" x2="0" y2="6" stroke="{pal["unattributed_hatch"]}" stroke-width="1.3"/>',
        "    </pattern>",
        "  </defs>",
        f'  <rect x="0" y="0" width="{int(width)}" height="{int(height)}" fill="{pal["bg"]}"/>',
        (
            f'  <text x="12" y="17" font-family="{pal["font_sans"]}" font-size="11.5" font-weight="650" '
            f'fill="{pal["text_primary"]}">Phase-Attributed GPU Wall Time &amp; Efficiency</text>'
        ),
        (
            f'  <text x="12" y="29" font-family="{pal["font_sans"]}" font-size="8.5" '
            f'fill="{pal["text_secondary"]}">{html.escape(subtitle)}</text>'
        ),
    ]

    # Compact 2x3 legend
    legend_cols = [12.0, 146.0, 250.0]
    for idx, (_key, label, fill) in enumerate(phase_order):
        lx = legend_cols[idx % 3]
        ly = 38.0 if idx < 3 else 51.0
        stroke_attr = f' stroke="{pal["text_secondary"]}" stroke-width="0.6"' if _key == "unattributed" else ""
        out.append(
            f'  <rect x="{lx:.1f}" y="{ly:.1f}" width="8" height="8" rx="1.5" fill="{fill}"{stroke_attr}/>'
        )
        out.append(
            f'  <text x="{lx + 11.5:.1f}" y="{ly + 7.0:.1f}" font-family="{pal["font_sans"]}" '
            f'font-size="8.0" fill="{pal["text_primary"]}">{html.escape(label)}</text>'
        )

    # Horizontal gridlines & y-axis ticks
    for step in range(y_steps + 1):
        val = y_max * step / float(y_steps)
        yy = y_px(val)
        stroke = pal["text_secondary"] if step == 0 else pal["border"]
        sw = "1.0" if step == 0 else "0.7"
        out.append(f'  <line x1="{pad_l:.1f}" y1="{yy:.1f}" x2="{width - pad_r:.1f}" y2="{yy:.1f}" stroke="{stroke}" stroke-width="{sw}"/>')
        out.append(
            f'  <text x="{pad_l - 6.0:.1f}" y="{yy + 3.0:.1f}" text-anchor="end" '
            f'font-family="{pal["font_mono"]}" font-size="8.0" fill="{pal["text_secondary"]}">{round(val)}</text>'
        )

    # Y-axis title
    y_mid = (plot_top + plot_bottom) / 2.0
    out.append(
        f'  <text x="12" y="{y_mid:.1f}" transform="rotate(-90 12 {y_mid:.1f})" text-anchor="middle" '
        f'font-family="{pal["font_sans"]}" font-size="8.5" font-weight="600" fill="{pal["text_secondary"]}">'
        f'GPU Wall Time (s)</text>'
    )

    # Stacked bars + data-accurate 95% CI whiskers (only drawn geometrically when >= 3 px tall
    # so sub-pixel CIs do not merge into a smudge on top of the teardown segment; exact ±CI is
    # always printed above each bar).
    for (tier, mode, short_lbl), bx in zip(bars_spec, bar_xs, strict=True):
        cell = cell_map.get((tier, mode))
        cx = bx + bar_w / 2.0
        if cell:
            phases_s = cell.get("phases_s") or {}
            cum = 0.0
            for pkey, _plbl, fill in phase_order:
                val = float((phases_s.get(pkey) or {}).get("mean") or 0.0)
                if val <= 0.0:
                    continue
                y0 = y_px(cum + val)
                y1 = y_px(cum)
                seg_h = max(0.8, y1 - y0)
                stroke_attr = f' stroke="{pal["text_secondary"]}" stroke-width="0.6"' if pkey == "unattributed" else ""
                out.append(
                    f'  <rect x="{bx:.1f}" y="{y0:.1f}" width="{bar_w:.1f}" height="{seg_h:.1f}" '
                    f'fill="{fill}"{stroke_attr}/>'
                )
                cum += val
            tot_stat = cell.get("total_wall_s") or {}
            tot_m = float(tot_stat.get("mean") or cum)
            tot_hw = float(tot_stat.get("half_width") or 0.0)
            wy_hi = y_px(tot_m + tot_hw)
            wy_lo = y_px(max(0.0, tot_m - tot_hw))
            draw_whisker = tot_hw > 0.0 and (wy_lo - wy_hi) >= 3.0
            if draw_whisker:
                # Subtle white halo keeps the lower whisker legible over dark teardown bars.
                out.append(f'  <line x1="{cx:.1f}" y1="{wy_hi:.1f}" x2="{cx:.1f}" y2="{wy_lo:.1f}" stroke="{pal["bg"]}" stroke-width="2.4"/>')
                out.append(f'  <line x1="{cx - 4.0:.1f}" y1="{wy_hi:.1f}" x2="{cx + 4.0:.1f}" y2="{wy_hi:.1f}" stroke="{pal["bg"]}" stroke-width="2.4"/>')
                out.append(f'  <line x1="{cx - 4.0:.1f}" y1="{wy_lo:.1f}" x2="{cx + 4.0:.1f}" y2="{wy_lo:.1f}" stroke="{pal["bg"]}" stroke-width="2.4"/>')
                out.append(f'  <line x1="{cx:.1f}" y1="{wy_hi:.1f}" x2="{cx:.1f}" y2="{wy_lo:.1f}" stroke="{pal["text_primary"]}" stroke-width="1.1"/>')
                out.append(f'  <line x1="{cx - 4.0:.1f}" y1="{wy_hi:.1f}" x2="{cx + 4.0:.1f}" y2="{wy_hi:.1f}" stroke="{pal["text_primary"]}" stroke-width="1.1"/>')
                out.append(f'  <line x1="{cx - 4.0:.1f}" y1="{wy_lo:.1f}" x2="{cx + 4.0:.1f}" y2="{wy_lo:.1f}" stroke="{pal["text_primary"]}" stroke-width="1.1"/>')
            if tot_hw > 0.0:
                if tot_hw < 10.0:
                    bar_lbl = f"{tot_m:.1f}±{tot_hw:.1f}s"
                else:
                    bar_lbl = f"{tot_m:.0f}±{tot_hw:.0f}s"
            else:
                bar_lbl = f"{tot_m:.0f}s"
            anchor_y = wy_hi if draw_whisker else y_px(tot_m)
            top_lbl_y = max(plot_top + 6.0, anchor_y - 4.0)
            out.append(
                f'  <text x="{cx:.1f}" y="{top_lbl_y:.1f}" text-anchor="middle" '
                f'font-family="{pal["font_mono"]}" font-size="7.1" font-weight="600" fill="{pal["text_primary"]}">{html.escape(bar_lbl)}</text>'
            )
        out.append(
            f'  <text x="{cx:.1f}" y="{plot_bottom + 11.5:.1f}" text-anchor="middle" '
            f'font-family="{pal["font_sans"]}" font-size="8.0" fill="{pal["text_primary"]}">{html.escape(short_lbl)}</text>'
        )

    # Group headers
    out.append(
        f'  <text x="{group_centers[0]:.1f}" y="{plot_bottom + 24.0:.1f}" text-anchor="middle" '
        f'font-family="{pal["font_sans"]}" font-size="8.8" font-weight="650" fill="{pal["text_primary"]}">Short eval</text>'
    )
    out.append(
        f'  <text x="{group_centers[1]:.1f}" y="{plot_bottom + 24.0:.1f}" text-anchor="middle" '
        f'font-family="{pal["font_sans"]}" font-size="8.8" font-weight="650" fill="{pal["text_primary"]}">Long eval</text>'
    )

    # Bottom callout strip (compact labels guarantee zero right-edge overflow even for 4-5 digit J/sample)
    box_y = 231.0
    box_h = 46.0
    out.append(
        f'  <rect x="12" y="{box_y:.1f}" width="{width - 24:.1f}" height="{box_h:.1f}" rx="4" '
        f'fill="{pal["inset"]}" stroke="{pal["border"]}" stroke-width="0.8"/>'
    )
    out.append(
        f'  <text x="19" y="{box_y + 12.5:.1f}" font-family="{pal["font_sans"]}" font-size="7.9" '
        f'font-weight="650" fill="{pal["energy_accent"]}">Whole-job vs. eval-only J/sample (CG vs. Eager; CG = CUDA-graph)</text>'
    )

    def _fmt_j(stat: dict[str, Any] | None) -> str | None:
        if not isinstance(stat, dict) or stat.get("mean") is None:
            return None
        m = float(stat["mean"])
        hw = stat.get("half_width")
        if hw is not None and float(hw) > 0.0 and stat.get("interval_kind") == "t_ci95":
            hw_r = max(1, round(float(hw)))
            return f"{m:.0f}±{hw_r}"
        return f"{m:.0f}"

    def _pair_text(tier: str, title: str) -> str:
        cg = cell_map.get((tier, "cuda_graph")) or {}
        eg = cell_map.get((tier, "enforce_eager")) or {}
        cg_w_stat = cg.get("whole_job_j_per_sample")
        eg_w_stat = eg.get("whole_job_j_per_sample")
        cg_e_stat = cg.get("eval_only_j_per_sample")
        eg_e_stat = eg.get("eval_only_j_per_sample")
        cg_w_s, eg_w_s = _fmt_j(cg_w_stat), _fmt_j(eg_w_stat)
        cg_e_s, eg_e_s = _fmt_j(cg_e_stat), _fmt_j(eg_e_stat)
        if None in (cg_w_s, eg_w_s, cg_e_s, eg_e_s):
            return f"{title}: pending campaign data"
        win_w = _short_winner_label(rankings.get(f"{tier}_whole_job"), float(cg_w_stat["mean"]), float(eg_w_stat["mean"]))
        win_e = _short_winner_label(rankings.get(f"{tier}_eval_only"), float(cg_e_stat["mean"]), float(eg_e_stat["mean"]))
        return (
            f"{title}: all {cg_w_s} vs {eg_w_s} ({win_w}) · "
            f"eval {cg_e_s} vs {eg_e_s} ({win_e})"
        )

    line_short = _pair_text("short", "Short")
    line_long = _pair_text("long", "Long ")
    max_len = max(len(line_short), len(line_long))
    callout_font = "6.8" if max_len > 62 else "7.2"
    out.append(
        f'  <text x="19" y="{box_y + 25.5:.1f}" font-family="{pal["font_mono"]}" font-size="{callout_font}" '
        f'fill="{pal["text_primary"]}">{html.escape(line_short)}</text>'
    )
    out.append(
        f'  <text x="19" y="{box_y + 38.0:.1f}" font-family="{pal["font_mono"]}" font-size="{callout_font}" '
        f'fill="{pal["text_primary"]}">{html.escape(line_long)}</text>'
    )
    out.append("</svg>\n")
    return "\n".join(out)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Render deterministic 1-column phase-breakdown SVG")
    parser.add_argument("--in", dest="in_path", type=Path, required=True)
    parser.add_argument("--out", dest="out_path", type=Path, required=True)
    parser.add_argument("--tokens", type=Path, default=DEFAULT_TOKENS_PATH)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    data = json.loads(args.in_path.read_text(encoding="utf-8"))
    svg = render_phase_breakdown_svg(data, tokens_path=args.tokens)
    args.out_path.parent.mkdir(parents=True, exist_ok=True)
    args.out_path.write_text(svg, encoding="utf-8")
    print(f"Wrote deterministic phase-breakdown SVG to {args.out_path} ({len(svg)} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
