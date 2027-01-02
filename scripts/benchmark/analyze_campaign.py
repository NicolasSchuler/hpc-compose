#!/usr/bin/env python3
"""Backward-compatible CLI entrypoint and re-export shim for benchmark campaign analysis.

Pure Python 3.11+ stdlib only. Delegates all statistical modeling, loading,
validation, scenario analysis, and rendering to `scripts/benchmark/analysis/`.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

BENCHMARK_DIR = Path(__file__).resolve().parent
SCRIPTS_DIR = BENCHMARK_DIR.parent
for _entry in (str(BENCHMARK_DIR), str(SCRIPTS_DIR)):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    AnalysisInputs,
    LoaderContext,
    extract_report_payload,
    main,
    mean_ci95,
    render_paper_macros,
    render_table1_latex,
    render_table1_markdown,
    render_table2_latex,
    render_table2_markdown,
    t_crit_95,
    welch_diff_ci95,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    analyze_blackout_and_integrity as _analyze_blackout_and_integrity,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    analyze_perturbation_and_fidelity as _analyze_perturbation_and_fidelity,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    analyze_phase_eval as _analyze_phase_eval,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    analyze_portability as _analyze_portability,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    assess_job_sampling_adequacy as _assess_job_sampling_adequacy_model,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    build_parser as _build_parser,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    load_report_inclusions as _load_report_inclusions,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    load_stats_for_job as _load_stats_for_job,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    load_undersampled_diff_models as _load_undersampled_diff_models,
)
from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    validate_lifecycle_payload as _validate_lifecycle_payload,
)


def _assess_job_sampling_adequacy(
    job_id: str,
    stats: Mapping[str, Any] | None,
    *,
    trial: Mapping[str, Any] | None = None,
    archive_root: Path | None = None,
    hpc_bin: str = "hpc-compose",
    text_cache: dict[str, str] | None = None,
) -> dict[str, Any]:
    return _assess_job_sampling_adequacy_model(
        job_id,
        stats,
        trial=trial,
        archive_root=archive_root,
        hpc_bin=hpc_bin,
        text_cache=text_cache,
    ).to_dict()


def validate_lifecycle_payload(payload: Any) -> dict[str, Any] | None:
    """Validates `--lifecycle-json` and returns a JSON-compatible summary dict (or None)."""
    summary = _validate_lifecycle_payload(payload)
    return summary.to_dict() if summary is not None else None


def analyze_perturbation_and_fidelity(
    trials: Sequence[Mapping[str, Any]],
    *,
    stats_by_job: Mapping[str, Mapping[str, Any]],
    truth_dir: Path | None = None,
    equiv_margin_pct: float = 5.0,
    archive_root: Path | None = None,
    hpc_bin: str = "hpc-compose",
) -> dict[str, Any]:
    """Computes Table 1 rows as a JSON-compatible dict."""
    inputs = AnalysisInputs(
        stats_by_job=stats_by_job,
        truth_dir=truth_dir,
        archive_root=archive_root,
        hpc_bin=hpc_bin,
        equiv_margin_pct=equiv_margin_pct,
    )
    return _analyze_perturbation_and_fidelity(trials, inputs).to_dict()


def analyze_portability(
    trials: Sequence[Mapping[str, Any]],
    *,
    stats_by_job: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any] | None:
    """Computes Pyxis vs. Apptainer portability contrasts as a JSON-compatible dict."""
    result = _analyze_portability(trials, stats_by_job=stats_by_job)
    return result.to_dict() if result is not None else None


def analyze_blackout_and_integrity(
    trials: Sequence[Mapping[str, Any]],
    inputs: AnalysisInputs | None = None,
    *,
    stats_by_job: Mapping[str, Mapping[str, Any]] | None = None,
    truth_dir: Path | None = None,
    report_inclusions: Mapping[str, Mapping[str, Any]] | None = None,
    undersampled_diff_model: Mapping[str, Any] | None = None,
    undersampled_diff_models: Mapping[str, Mapping[str, Any]] | None = None,
    archive_root: Path | None = None,
    hpc_bin: str = "hpc-compose",
    canary_audit: Mapping[str, Any] | None = None,
    lifecycle_summary: Mapping[str, Any] | None = None,
    portability: Mapping[str, Any] | None = None,
    energy_tolerance_j: float | None = None,
    sampler_timeout_s: float = 2.0,
) -> dict[str, Any]:
    """Computes Table 2 rows as a JSON-compatible dict (accepts `AnalysisInputs` or legacy kwargs)."""
    resolved = (
        inputs
        if inputs is not None
        else AnalysisInputs(
            stats_by_job=stats_by_job or {},
            truth_dir=truth_dir,
            report_inclusions=report_inclusions,
            undersampled_diff_model=undersampled_diff_model,
            undersampled_diff_models=undersampled_diff_models,
            archive_root=archive_root,
            hpc_bin=hpc_bin,
            canary_audit=canary_audit,
            lifecycle_summary=lifecycle_summary,
            portability=portability,
            energy_tolerance_j=energy_tolerance_j,
            sampler_timeout_s=sampler_timeout_s,
        )
    )
    return _analyze_blackout_and_integrity(trials, resolved).to_dict()


def analyze_phase_eval(
    trials: Sequence[Mapping[str, Any]],
    *,
    stats_by_job: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """Computes phase-attributed GPU wall time, J/sample, and break-even as a JSON-compatible dict."""
    return _analyze_phase_eval(trials, stats_by_job=stats_by_job).to_dict()


__all__ = [
    "AnalysisInputs",
    "LoaderContext",
    "_assess_job_sampling_adequacy",
    "_build_parser",
    "_load_report_inclusions",
    "_load_stats_for_job",
    "_load_undersampled_diff_models",
    "analyze_blackout_and_integrity",
    "analyze_perturbation_and_fidelity",
    "analyze_phase_eval",
    "analyze_portability",
    "extract_report_payload",
    "main",
    "mean_ci95",
    "render_paper_macros",
    "render_table1_latex",
    "render_table1_markdown",
    "render_table2_latex",
    "render_table2_markdown",
    "t_crit_95",
    "validate_lifecycle_payload",
    "welch_diff_ci95",
]


if __name__ == "__main__":
    raise SystemExit(main())
