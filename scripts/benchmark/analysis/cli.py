"""CLI entrypoint and campaign orchestration for `scripts/benchmark/analyze_campaign.py`.

Pure Python 3.11+ stdlib only.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from .lifecycle import validate_lifecycle_payload
from .loaders import (
    load_all_stats,
    load_report_inclusions,
    load_undersampled_diff_models,
)
from .models import AnalysisInputs, LoaderContext
from .renderers import (
    render_paper_macros,
    render_table1_latex,
    render_table1_markdown,
    render_table2_latex,
    render_table2_markdown,
)
from .scenarios import (
    analyze_blackout_and_integrity,
    analyze_perturbation_and_fidelity,
    analyze_phase_eval,
    analyze_portability,
    is_clean_undersampled_trial,
    scenario_of,
)


def build_parser() -> argparse.ArgumentParser:
    """Builds the CLI argument parser for benchmark campaign analysis."""
    parser = argparse.ArgumentParser(
        description="Analyze exported benchmark campaign archives into paper tables & phase chart data"
    )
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


def select_healthy_peers(
    trials: Sequence[Mapping[str, Any]],
) -> tuple[list[str], list[str], str | None, dict[str, str]]:
    """Selects blackout IDs, undersampled IDs, fallback healthy peer, and per-job healthy peers."""
    blackout_ids = [
        str(t["job_id"]) for t in trials if scenario_of(t) == "blackout" and t.get("job_id")
    ]
    undersampled_trials = [t for t in trials if is_clean_undersampled_trial(t) and t.get("job_id")]
    undersampled_ids = [str(t["job_id"]) for t in undersampled_trials]
    healthy_ref = next(
        (
            str(t["job_id"])
            for t in trials
            if scenario_of(t) not in ("blackout",)
            and t.get("job_id")
            and str(t["job_id"]) not in undersampled_ids
            and t.get("metrics_enabled", True)
        ),
        None,
    ) or next(
        (str(t["job_id"]) for t in trials if scenario_of(t) != "blackout" and t.get("job_id")),
        None,
    )
    healthy_ref_by_job: dict[str, str] = {}
    for trial in undersampled_trials:
        jid = str(trial["job_id"])
        scen = scenario_of(trial)
        mode = trial.get("load_mode")
        peer = (
            next(
                (
                    str(cand["job_id"])
                    for cand in trials
                    if scenario_of(cand) == scen
                    and cand.get("load_mode") == mode
                    and cand.get("interval_s") == 5
                    and cand.get("job_id")
                    and str(cand["job_id"]) not in undersampled_ids
                ),
                None,
            )
            or healthy_ref
        )
        if peer:
            healthy_ref_by_job[jid] = peer
    return blackout_ids, undersampled_ids, healthy_ref, healthy_ref_by_job


def _load_optional_json(path: Path | None) -> Any:
    if path is not None and path.is_file():
        return json.loads(path.read_text(encoding="utf-8"))
    return None


def main(argv: Sequence[str] | None = None) -> int:
    """Runs the benchmark campaign analysis pipeline and writes tables, JSON, and LaTeX macros."""
    args = build_parser().parse_args(argv)
    manifest = json.loads(args.manifest.read_text(encoding="utf-8"))
    trials = manifest.get("trials") or []

    loader_ctx = LoaderContext(
        archive_root=args.archive_root,
        stats_dir=args.stats_dir,
        report_html=args.report_html,
        hpc_bin=args.hpc_compose_bin,
    )
    stats_by_job = load_all_stats(trials, loader_ctx)

    blackout_ids, undersampled_ids, healthy_ref, healthy_ref_by_job = select_healthy_peers(trials)
    inclusions = load_report_inclusions(
        archive_root=args.archive_root,
        report_html=args.report_html,
        blackout_job_ids=blackout_ids,
        healthy_ref_job_id=healthy_ref,
        hpc_bin=args.hpc_compose_bin,
    )
    undersampled_diff_models = load_undersampled_diff_models(
        archive_root=args.archive_root,
        report_html=args.report_html,
        undersampled_job_ids=undersampled_ids,
        healthy_ref_job_id=healthy_ref,
        healthy_ref_by_job=healthy_ref_by_job,
        hpc_bin=args.hpc_compose_bin,
    )

    canary = _load_optional_json(args.canary_audit_json)
    lifecycle_summary = validate_lifecycle_payload(_load_optional_json(args.lifecycle_json))

    t1_inputs = AnalysisInputs(
        stats_by_job=stats_by_job,
        truth_dir=args.truth_dir,
        archive_root=args.archive_root,
        hpc_bin=args.hpc_compose_bin,
        equiv_margin_pct=args.equiv_margin_pct,
    )
    t1 = analyze_perturbation_and_fidelity(trials, t1_inputs)
    portability = analyze_portability(trials, stats_by_job=stats_by_job)
    t2_inputs = AnalysisInputs(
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
    t2 = analyze_blackout_and_integrity(trials, t2_inputs)
    pe = analyze_phase_eval(trials, stats_by_job=stats_by_job)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    (args.out_dir / "table1.json").write_text(json.dumps(t1.to_dict(), indent=2) + "\n", encoding="utf-8")
    (args.out_dir / "table1.md").write_text(render_table1_markdown(t1), encoding="utf-8")
    (args.out_dir / "table1.tex").write_text(render_table1_latex(t1), encoding="utf-8")
    (args.out_dir / "table2.json").write_text(json.dumps(t2.to_dict(), indent=2) + "\n", encoding="utf-8")
    (args.out_dir / "table2.md").write_text(render_table2_markdown(t2), encoding="utf-8")
    (args.out_dir / "table2.tex").write_text(render_table2_latex(t2), encoding="utf-8")
    (args.out_dir / "phase_breakdown_data.json").write_text(
        json.dumps(pe.to_dict(), indent=2) + "\n", encoding="utf-8"
    )
    (args.out_dir / "paper_macros.tex").write_text(
        render_paper_macros(t1, t2, pe, portability=portability, lifecycle_summary=lifecycle_summary),
        encoding="utf-8",
    )
    print(
        f"Wrote Table 1, Table 2 (md+tex), phase_breakdown_data.json, and paper_macros.tex to {args.out_dir}"
    )
    return 0
