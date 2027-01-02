"""Frozen dataclass schemas for benchmark campaign statistical analysis.

Pure Python 3.11+ stdlib only. Replaces untyped nested dictionaries and wide
positional parameter lists with immutable, serializable data models while
preserving the exact JSON wire contracts consumed by plotting and paper tools.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class MeanCI:
    """Mean, standard deviation, and 95% interval summary for a numeric sample."""

    n: int
    mean: float | None
    sd: float | None
    ci_lo: float | None
    ci_hi: float | None
    half_width: float | None
    interval_kind: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "n": self.n,
            "mean": self.mean,
            "sd": self.sd,
            "ci_lo": self.ci_lo,
            "ci_hi": self.ci_hi,
            "half_width": self.half_width,
            "interval_kind": self.interval_kind,
        }


@dataclass(frozen=True)
class WelchDiffCI:
    """Two-sample Welch mean difference, 95% CI, Hedges' g, and optional TOST equivalence."""

    delta: float | None
    ci_lo: float | None
    ci_hi: float | None
    half_width: float | None
    hedges_g: float | None = None
    equivalent: bool | None = None
    equiv_test: str | None = None
    include_equiv_test: bool = False
    include_hedges_g: bool = True

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "delta": self.delta,
            "ci_lo": self.ci_lo,
            "ci_hi": self.ci_hi,
            "half_width": self.half_width,
        }
        if self.include_hedges_g:
            out["hedges_g"] = self.hedges_g
        out["equivalent"] = self.equivalent
        if self.include_equiv_test or self.equiv_test is not None:
            out["equiv_test"] = self.equiv_test
        return out


@dataclass(frozen=True)
class AdequacyAssessment:
    """Sampling-adequacy classification for a single job's telemetry stream."""

    source: str
    binary_warned: bool
    warned: bool
    blocks_energy: bool
    kind: str
    marker: str
    latex_marker: str
    sample_count: int | None
    interval_s: float | None
    warning: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "binary_warned": self.binary_warned,
            "warned": self.warned,
            "blocks_energy": self.blocks_energy,
            "kind": self.kind,
            "marker": self.marker,
            "latex_marker": self.latex_marker,
            "sample_count": self.sample_count,
            "interval_s": self.interval_s,
            "warning": self.warning,
        }


@dataclass(frozen=True)
class AdequacyCellSummary:
    """Aggregated sampling-adequacy warning metadata attached to a Table 1 error cell."""

    warning_kind: str
    warning_marker: str
    warning_latex_marker: str
    warned_count: int
    total_count: int
    adequacy_sources: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "warning_kind": self.warning_kind,
            "warning_marker": self.warning_marker,
            "warning_latex_marker": self.warning_latex_marker,
            "warned_count": self.warned_count,
            "total_count": self.total_count,
            "adequacy_sources": list(self.adequacy_sources),
        }


@dataclass(frozen=True)
class FidelityStat:
    """Mean/CI energy error stat with optional block counts and sampling-adequacy marker."""

    stat: MeanCI
    adequacy: AdequacyCellSummary | None = None
    n_blocks: int | None = None
    n_trials: int | None = None

    def to_dict(self) -> dict[str, Any]:
        out = self.stat.to_dict()
        if self.n_blocks is not None:
            out["n_blocks"] = self.n_blocks
        if self.n_trials is not None:
            out["n_trials"] = self.n_trials
        if self.adequacy is not None:
            out.update(self.adequacy.to_dict())
        return out


@dataclass(frozen=True)
class WarningNote:
    """Footnote legend entry for Table 1 sampling-adequacy markers."""

    symbol: str
    latex: str
    kind: str
    description: str

    def to_dict(self) -> dict[str, str]:
        return {
            "symbol": self.symbol,
            "latex": self.latex,
            "kind": self.kind,
            "description": self.description,
        }


@dataclass(frozen=True)
class Table1Row:
    """Single arm row in Table 1 (perturbation, fidelity, cadence, and controller RPCs)."""

    arm: str
    n_perturbation: int
    p99_ms: MeanCI
    p99_delta_ms: WelchDiffCI | None
    p99_delta_pct: WelchDiffCI
    steady_err_pct: FidelityStat
    bursty_err_pct: FidelityStat
    measured_interval_s: MeanCI
    sampler_step_rpcs: MeanCI
    net_total_rpcs: MeanCI

    def to_dict(self) -> dict[str, Any]:
        return {
            "arm": self.arm,
            "n_perturbation": self.n_perturbation,
            "p99_ms": self.p99_ms.to_dict(),
            "p99_delta_ms": self.p99_delta_ms.to_dict() if self.p99_delta_ms is not None else None,
            "p99_delta_pct": self.p99_delta_pct.to_dict(),
            "steady_err_pct": self.steady_err_pct.to_dict(),
            "bursty_err_pct": self.bursty_err_pct.to_dict(),
            "measured_interval_s": self.measured_interval_s.to_dict(),
            "sampler_step_rpcs": self.sampler_step_rpcs.to_dict(),
            "net_total_rpcs": self.net_total_rpcs.to_dict(),
        }


@dataclass(frozen=True)
class Table1Result:
    """Complete Table 1 analysis output."""

    equiv_margin_pct: float
    equiv_test: str
    sdiag_resets_skipped: int
    warning_notes: Mapping[str, WarningNote]
    rows: tuple[Table1Row, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "equiv_margin_pct": self.equiv_margin_pct,
            "equiv_test": self.equiv_test,
            "sdiag_resets_skipped": self.sdiag_resets_skipped,
            "warning_notes": {key: note.to_dict() for key, note in self.warning_notes.items()},
            "rows": [row.to_dict() for row in self.rows],
        }


@dataclass(frozen=True)
class LifecycleDrillSummary:
    """Summary for one validated dev-cluster evaluation drill."""

    id: str
    scenario: str
    tier: str
    passed: bool
    reps: int | None = None
    passed_reps: int | None = None
    result: str | None = None

    def to_dict(self) -> dict[str, Any]:
        if self.result is not None:
            return {
                "id": self.id,
                "scenario": self.scenario,
                "tier": self.tier,
                "passed": self.passed,
                "result": self.result,
            }
        return {
            "id": self.id,
            "scenario": self.scenario,
            "tier": self.tier,
            "reps": self.reps,
            "passed_reps": self.passed_reps,
            "passed": self.passed,
        }


@dataclass(frozen=True)
class LifecycleSummary:
    """Validated summary of structured per-rep or legacy-list lifecycle drill reports."""

    format: str
    tool_version: str | None
    reps: int | None
    drills_total: int
    drills_passed: int
    repetitions_total: int | None
    repetitions_passed: int | None
    all_passed: bool
    drills: tuple[LifecycleDrillSummary, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "format": self.format,
            "tool_version": self.tool_version,
            "reps": self.reps,
            "drills_total": self.drills_total,
            "drills_passed": self.drills_passed,
            "repetitions_total": self.repetitions_total,
            "repetitions_passed": self.repetitions_passed,
            "all_passed": self.all_passed,
            "drills": [drill.to_dict() for drill in self.drills],
        }


@dataclass(frozen=True)
class PortabilityBackendSummary:
    """Per-backend duration and energy stats for portability comparison."""

    model_load_s: MeanCI
    model_load_j: MeanCI
    eval_s: MeanCI
    eval_j: MeanCI
    wall_s: MeanCI
    total_j: MeanCI

    def to_dict(self) -> dict[str, Any]:
        return {
            "model_load_s": self.model_load_s.to_dict(),
            "model_load_j": self.model_load_j.to_dict(),
            "eval_s": self.eval_s.to_dict(),
            "eval_j": self.eval_j.to_dict(),
            "wall_s": self.wall_s.to_dict(),
            "total_j": self.total_j.to_dict(),
        }


@dataclass(frozen=True)
class PortabilityDeltas:
    """Pyxis-minus-Apptainer duration and energy contrasts."""

    model_load_s: WelchDiffCI
    model_load_j: WelchDiffCI
    model_load_j_pct: float | None
    eval_s: WelchDiffCI
    eval_j: WelchDiffCI
    eval_j_pct: float | None
    wall_s: WelchDiffCI
    total_j: WelchDiffCI

    def to_dict(self) -> dict[str, Any]:
        return {
            "model_load_s": self.model_load_s.to_dict(),
            "model_load_j": self.model_load_j.to_dict(),
            "model_load_j_pct": self.model_load_j_pct,
            "eval_s": self.eval_s.to_dict(),
            "eval_j": self.eval_j.to_dict(),
            "eval_j_pct": self.eval_j_pct,
            "wall_s": self.wall_s.to_dict(),
            "total_j": self.total_j.to_dict(),
        }


@dataclass(frozen=True)
class PortabilityResult:
    """Complete Pyxis vs. Apptainer portability analysis."""

    scenario: str
    tier: str
    n_blocks: int
    n_pyxis: int
    n_apptainer: int
    n_label: str
    order_alternated: bool
    delta_direction: str
    pyxis: PortabilityBackendSummary
    apptainer: PortabilityBackendSummary
    deltas: PortabilityDeltas
    summary_text: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "tier": self.tier,
            "n_blocks": self.n_blocks,
            "n_pyxis": self.n_pyxis,
            "n_apptainer": self.n_apptainer,
            "n_label": self.n_label,
            "order_alternated": self.order_alternated,
            "delta_direction": self.delta_direction,
            "pyxis": self.pyxis.to_dict(),
            "apptainer": self.apptainer.to_dict(),
            "deltas": self.deltas.to_dict(),
            "summary_text": self.summary_text,
        }


@dataclass(frozen=True)
class MethodRates:
    """Pass-rate fractions (`k/n` or `—`) across validity rule dimensions."""

    all_passed: str
    bound_sound: str
    disclosure_accurate: str
    gated_excluded: str

    def to_dict(self) -> dict[str, str]:
        return {
            "all_passed": self.all_passed,
            "bound_sound": self.bound_sound,
            "disclosure_accurate": self.disclosure_accurate,
            "gated_excluded": self.gated_excluded,
        }


@dataclass(frozen=True)
class UndersampledRow:
    """Table 2 Group A row for clean 30s undersampled trials."""

    scenario: str
    tier: str
    n: int
    naive: MethodRates
    careful: MethodRates
    hpc_compose: MethodRates
    stats_warned_count: int
    diff_blocked_count: int
    diff_checked: bool
    diff_checked_count: int
    mean_sample_count: float | None
    mean_coverage_ratio: float | None
    kind: str = "undersampled"

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "tier": self.tier,
            "kind": self.kind,
            "n": self.n,
            "naive": self.naive.to_dict(),
            "careful": self.careful.to_dict(),
            "hpc_compose": self.hpc_compose.to_dict(),
            "stats_warned_count": self.stats_warned_count,
            "diff_blocked_count": self.diff_blocked_count,
            "diff_checked": self.diff_checked,
            "diff_checked_count": self.diff_checked_count,
            "mean_sample_count": self.mean_sample_count,
            "mean_coverage_ratio": self.mean_coverage_ratio,
        }


@dataclass(frozen=True)
class BlackoutRow:
    """Table 2 Group A row for load-transition blackout trials at one gap duration."""

    scenario: str
    tier: str
    n: int
    naive: MethodRates
    careful: MethodRates
    hpc_compose: MethodRates
    gate_observed_count: int
    skipped_count: int = 0
    kind: str = "blackout"

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "scenario": self.scenario,
            "tier": self.tier,
            "kind": self.kind,
            "n": self.n,
            "naive": self.naive.to_dict(),
            "careful": self.careful.to_dict(),
            "hpc_compose": self.hpc_compose.to_dict(),
            "gate_observed_count": self.gate_observed_count,
        }
        if self.skipped_count:
            out["skipped_count"] = self.skipped_count
        return out


@dataclass(frozen=True)
class AuditCheckRow:
    """Table 2 Group C row for provenance and redaction canary checks."""

    check: str
    result: str

    def to_dict(self) -> dict[str, str]:
        return {
            "check": self.check,
            "result": self.result,
        }


@dataclass(frozen=True)
class Table2Result:
    """Complete Table 2 analysis output."""

    group_a: tuple[UndersampledRow | BlackoutRow, ...]
    portability: PortabilityResult | Mapping[str, Any] | None
    group_c: tuple[AuditCheckRow, ...]
    devcluster_lifecycle: LifecycleSummary | Mapping[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        port_out = (
            self.portability.to_dict()
            if isinstance(self.portability, PortabilityResult)
            else (dict(self.portability) if self.portability is not None else None)
        )
        out: dict[str, Any] = {
            "group_a": [row.to_dict() for row in self.group_a],
            "portability": port_out,
            "group_c": [row.to_dict() for row in self.group_c],
        }
        if self.devcluster_lifecycle is not None:
            out["devcluster_lifecycle"] = (
                self.devcluster_lifecycle.to_dict()
                if isinstance(self.devcluster_lifecycle, LifecycleSummary)
                else dict(self.devcluster_lifecycle)
            )
        return out


@dataclass(frozen=True)
class PhaseEvalCell:
    """Aggregated phase-attributed wall time and energy efficiency for one (tier, mode) cell."""

    duration_tier: str
    serving_mode: str
    label: str
    n: int
    phases_s: Mapping[str, MeanCI]
    total_wall_s: MeanCI
    total_gpu_wh: MeanCI
    whole_job_j_per_sample: MeanCI
    eval_only_j_per_sample: MeanCI

    def to_dict(self) -> dict[str, Any]:
        return {
            "duration_tier": self.duration_tier,
            "serving_mode": self.serving_mode,
            "label": self.label,
            "n": self.n,
            "phases_s": {key: stat.to_dict() for key, stat in self.phases_s.items()},
            "total_wall_s": self.total_wall_s.to_dict(),
            "total_gpu_wh": self.total_gpu_wh.to_dict(),
            "whole_job_j_per_sample": self.whole_job_j_per_sample.to_dict(),
            "eval_only_j_per_sample": self.eval_only_j_per_sample.to_dict(),
        }


@dataclass(frozen=True)
class PhaseEvalCellCollection:
    """Structured result of collecting raw and summarized values for one phase-eval cell."""

    cell: PhaseEvalCell
    whole_j_per_sample: tuple[float, ...]
    eval_j_per_sample: tuple[float, ...]
    overhead_j_vals: tuple[float, ...]
    total_j_vals: tuple[float, ...]
    effective_limit: int | None


@dataclass(frozen=True)
class ModeContrast:
    """Welch contrast between CUDA-graph and Eager serving modes."""

    diff: WelchDiffCI | None
    ci_winner: str | None
    point_winner: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "diff": self.diff.to_dict() if self.diff is not None else None,
            "ci_winner": self.ci_winner,
            "point_winner": self.point_winner,
        }


@dataclass(frozen=True)
class TierBreakeven:
    """Implied energy break-even estimate derived from one phase-eval duration tier."""

    samples: int | None
    overhead_delta_j: WelchDiffCI
    eval_savings_j_per_sample: WelchDiffCI
    implied_samples: float | None
    ci_low_samples: float | None
    ci_high_samples: float | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "samples": self.samples,
            "overhead_delta_j": self.overhead_delta_j.to_dict(),
            "eval_savings_j_per_sample": self.eval_savings_j_per_sample.to_dict(),
            "implied_samples": self.implied_samples,
            "ci_low_samples": self.ci_low_samples,
            "ci_high_samples": self.ci_high_samples,
        }


@dataclass(frozen=True)
class MeasuredBreakeven:
    """Direct empirical validation of the energy break-even regime (e.g., 500 samples)."""

    samples: int | None
    n_blocks: int
    n_cuda_graph: int
    n_enforce_eager: int
    order_alternated: bool
    cells: Mapping[str, PhaseEvalCell]
    whole_job: ModeContrast
    eval_only: ModeContrast
    cuda_graph_wins_whole_job: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "samples": self.samples,
            "n_blocks": self.n_blocks,
            "n_cuda_graph": self.n_cuda_graph,
            "n_enforce_eager": self.n_enforce_eager,
            "order_alternated": self.order_alternated,
            "cells": {mode: cell.to_dict() for mode, cell in self.cells.items()},
            "whole_job": self.whole_job.to_dict(),
            "eval_only": self.eval_only.to_dict(),
            "cuda_graph_wins_whole_job": self.cuda_graph_wins_whole_job,
        }


@dataclass(frozen=True)
class BreakevenAnalysis:
    """Combined implied and optional measured break-even analysis."""

    tiers: Mapping[str, TierBreakeven]
    predicted_low_samples: int | None
    predicted_high_samples: int | None
    linear_two_point_samples: float | None
    measured: MeasuredBreakeven | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "tiers": {tier: info.to_dict() for tier, info in self.tiers.items()},
            "predicted_low_samples": self.predicted_low_samples,
            "predicted_high_samples": self.predicted_high_samples,
            "linear_two_point_samples": self.linear_two_point_samples,
            "measured": self.measured.to_dict() if self.measured is not None else None,
        }


@dataclass(frozen=True)
class PhaseEvalRankings:
    """Whole-job vs. eval-only ranking inversion outcomes for Short and Long tiers."""

    definition: str
    short_whole_job: ModeContrast
    short_eval_only: ModeContrast
    long_whole_job: ModeContrast
    long_eval_only: ModeContrast
    short_ranking_inverted: bool
    long_ranking_inverted: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "definition": self.definition,
            "short_whole_job": self.short_whole_job.to_dict(),
            "short_eval_only": self.short_eval_only.to_dict(),
            "long_whole_job": self.long_whole_job.to_dict(),
            "long_eval_only": self.long_eval_only.to_dict(),
            "short_ranking_inverted": self.short_ranking_inverted,
            "long_ranking_inverted": self.long_ranking_inverted,
        }


@dataclass(frozen=True)
class PhaseEvalResult:
    """Complete phase-attributed evaluation analysis output."""

    cells: tuple[PhaseEvalCell, ...]
    rankings: PhaseEvalRankings
    breakeven: BreakevenAnalysis

    def to_dict(self) -> dict[str, Any]:
        return {
            "cells": [cell.to_dict() for cell in self.cells],
            "rankings": self.rankings.to_dict(),
            "breakeven": self.breakeven.to_dict(),
        }


@dataclass(frozen=True)
class LoaderContext:
    """Filesystem and CLI binary locations used to load archive stats and HTML reports."""

    archive_root: Path | None = None
    stats_dir: Path | None = None
    report_html: Path | None = None
    hpc_bin: str = "hpc-compose"


@dataclass(frozen=True)
class AnalysisInputs:
    """Grouped inputs for Table 1 and Table 2 campaign scenario analyzers."""

    stats_by_job: Mapping[str, Mapping[str, Any]] = field(default_factory=dict)
    truth_dir: Path | None = None
    report_inclusions: Mapping[str, Mapping[str, Any]] | None = None
    undersampled_diff_model: Mapping[str, Any] | None = None
    undersampled_diff_models: Mapping[str, Mapping[str, Any]] | None = None
    archive_root: Path | None = None
    hpc_bin: str = "hpc-compose"
    canary_audit: Mapping[str, Any] | None = None
    lifecycle_summary: LifecycleSummary | Mapping[str, Any] | None = None
    portability: PortabilityResult | Mapping[str, Any] | None = None
    energy_tolerance_j: float | None = None
    sampler_timeout_s: float = 2.0
    equiv_margin_pct: float = 5.0
