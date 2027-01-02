"""Unit tests for the typed `scripts/benchmark/analysis/` package and frozen dataclasses."""

from __future__ import annotations

import json
import math
import subprocess
import sys
import tempfile
import unittest
from dataclasses import FrozenInstanceError
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS_DIR = REPO_ROOT / "scripts"
BENCHMARK_DIR = SCRIPTS_DIR / "benchmark"
for _entry in (str(BENCHMARK_DIR), str(SCRIPTS_DIR)):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

from analysis import (  # noqa: E402  # standalone benchmark directory added to sys.path above
    AdequacyAssessment,
    AnalysisInputs,
    BlackoutRow,
    LifecycleSummary,
    MeanCI,
    PhaseEvalCellCollection,
    PhaseEvalResult,
    PortabilityResult,
    Table1Result,
    Table2Result,
    UndersampledRow,
    WelchDiffCI,
    analyze_blackout_and_integrity,
    analyze_perturbation_and_fidelity,
    analyze_phase_eval,
    analyze_portability,
    assess_job_sampling_adequacy,
    collect_phase_eval_cell,
    count_gpu_util_reversals,
    extract_report_payload,
    mean_ci95_stat,
    render_paper_macros,
    render_table1_latex,
    render_table1_markdown,
    render_table2_latex,
    render_table2_markdown,
    t_crit_95,
    validate_lifecycle_payload,
    welch_diff_ci95_stat,
)

import eval_baselines  # noqa: E402  # standalone scripts directory added to sys.path above


class StatsModelsTests(unittest.TestCase):
    def test_t_crit_95_boundaries_and_interpolation(self) -> None:
        self.assertAlmostEqual(t_crit_95(1.0), 12.7062, places=4)
        self.assertAlmostEqual(t_crit_95(0.5), 12.7062, places=4)
        self.assertAlmostEqual(t_crit_95(1000.0), 1.9600, places=4)
        self.assertAlmostEqual(t_crit_95(2000.0), 1.9600, places=4)
        # Halfway between df=30 (2.0423) and df=40 (2.0211)
        self.assertAlmostEqual(t_crit_95(35.0), (2.0423 + 2.0211) / 2.0, places=4)

    def test_mean_ci95_stat_returns_frozen_dataclass_for_all_sample_sizes(self) -> None:
        empty = mean_ci95_stat([math.nan, math.inf])
        self.assertIsInstance(empty, MeanCI)
        self.assertEqual(empty.interval_kind, "none")
        self.assertEqual(empty.n, 0)
        with self.assertRaises(FrozenInstanceError):
            empty.n = 99  # type: ignore[misc]

        single = mean_ci95_stat([42.5])
        self.assertEqual(single.interval_kind, "single")
        self.assertEqual(single.mean, 42.5)
        self.assertEqual(single.half_width, 0.0)

        pair = mean_ci95_stat([10.0, 14.0])
        self.assertEqual(pair.interval_kind, "observed_range")
        self.assertEqual(pair.ci_lo, 10.0)
        self.assertEqual(pair.ci_hi, 14.0)
        self.assertEqual(pair.half_width, 2.0)

        triple = mean_ci95_stat([10.0, 12.0, 14.0])
        self.assertEqual(triple.interval_kind, "t_ci95")
        self.assertEqual(triple.n, 3)
        self.assertEqual(triple.mean, 12.0)
        self.assertGreater(triple.half_width or 0.0, 0.0)

    def test_welch_diff_ci95_stat_tost_and_hedges_g(self) -> None:
        equiv = welch_diff_ci95_stat([100.1, 100.2, 99.9], [100.0, 100.1, 99.9], equiv_margin=5.0)
        self.assertIsInstance(equiv, WelchDiffCI)
        self.assertTrue(equiv.equivalent)
        self.assertEqual(equiv.equiv_test, "tost_alpha_0.025_via_95pct_ci")
        self.assertIsNotNone(equiv.hedges_g)

        non_equiv = welch_diff_ci95_stat([120.0, 121.0, 119.0], [100.0, 101.0, 99.0], equiv_margin=5.0)
        self.assertFalse(non_equiv.equivalent)
        self.assertGreater(non_equiv.delta or 0.0, 15.0)

        zero_var = welch_diff_ci95_stat([10.0, 10.0], [10.0, 10.0], equiv_margin=1.0)
        self.assertEqual(zero_var.delta, 0.0)
        self.assertEqual(zero_var.half_width, 0.0)
        self.assertIsNone(zero_var.hedges_g)
        self.assertTrue(zero_var.equivalent)


class LoadersAndAdequacyTests(unittest.TestCase):
    def test_extract_report_payload_and_inclusions_handle_malformed_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            valid = root / "valid.html"
            valid.write_text(
                '<script id="hpc-report-data" type="application/json">'
                '{"model":{"run_inclusions":[{"job_id":"42","included_by_default":false}]}}'
                "</script>",
                encoding="utf-8",
            )
            payload = extract_report_payload(valid)
            self.assertIn("model", payload)
            inclusions = eval_baselines.extract_report_inclusions(valid)
            self.assertIn("42", inclusions)
            self.assertFalse(inclusions["42"]["included_by_default"])

            malformed = root / "malformed.html"
            malformed.write_text(
                '<script id="hpc-report-data" type="application/json">{not valid json</script>',
                encoding="utf-8",
            )
            self.assertEqual(extract_report_payload(malformed), {})
            self.assertEqual(eval_baselines.extract_report_inclusions(malformed), {})

            empty = root / "missing.html"
            empty.write_text("<html><body>no payload</body></html>", encoding="utf-8")
            self.assertEqual(extract_report_payload(empty), {})
            self.assertEqual(eval_baselines.extract_report_inclusions(empty), {})

    def test_count_gpu_util_reversals_and_sampling_adequacy_modes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            gpu_jsonl = root / ".hpc-compose" / "55" / "metrics" / "gpu.jsonl"
            gpu_jsonl.parent.mkdir(parents=True)
            # Alternating 0 <-> 90 swings produce rapid reversals; MIG rows are ignored.
            vals = [0, 90, 5, 95, 0, 85, 10, 90, 0, 95]
            lines = [json.dumps({"utilization_gpu": v, "device_kind": "gpu"}) for v in vals]
            lines.append(json.dumps({"utilization_gpu": 50, "device_kind": "mig"}))
            lines.append("{corrupt json")
            gpu_jsonl.write_text("\n".join(lines) + "\n", encoding="utf-8")

            reversals, pairs, rate = count_gpu_util_reversals(gpu_jsonl)
            self.assertEqual(reversals, 8)
            self.assertEqual(pairs, 8)
            self.assertAlmostEqual(rate, 1.0, places=4)

            # Fallback heuristic detects rapid-swing aliasing from gpu.jsonl when stats lack adequacy.
            with mock.patch(
                "subprocess.run",
                return_value=subprocess.CompletedProcess(["hpc-compose"], 0, stdout="ok", stderr=""),
            ):
                adq = assess_job_sampling_adequacy(
                    "55",
                    {"summary": {"wall_seconds": 60.0, "gpu_util_pct": {"sample_count": 30}}, "sampler": {"interval_seconds": 2}},
                    archive_root=root,
                )
            self.assertIsInstance(adq, AdequacyAssessment)
            self.assertTrue(adq.warned)
            self.assertEqual(adq.kind, "rapid_swing")
            self.assertEqual(adq.marker, "‡")
            self.assertEqual(adq.source, "fallback")

            # stats_json explicit low-sample warning sets binary_warned and dagger marker.
            adq_json = assess_job_sampling_adequacy(
                "56",
                {
                    "sampling_adequacy": {
                        "tier": "coarse",
                        "sample_count": 6,
                        "interval_seconds": 30,
                        "too_few_samples": True,
                        "blocks_energy_comparison": True,
                        "warning": "Only 6 samples",
                    }
                },
            )
            self.assertTrue(adq_json.binary_warned)
            self.assertTrue(adq_json.blocks_energy)
            self.assertEqual(adq_json.kind, "low_sample")
            self.assertEqual(adq_json.marker, "†")


class TypedScenarioAndRendererTests(unittest.TestCase):
    def test_analyze_blackout_and_integrity_accepts_analysis_inputs_and_renders_from_dataclasses(self) -> None:
        lifecycle = validate_lifecycle_payload(
            {
                "tool_version": "hpc-compose 0.5.4",
                "reps": 1,
                "all_passed": True,
                "drills": [
                    {
                        "id": "walltime-kill",
                        "scenario": "TIMEOUT reconciliation",
                        "repetitions": [{"rep": 1, "passed": True, "stale_active_services": 0}],
                    }
                ],
            }
        )
        self.assertIsInstance(lifecycle, LifecycleSummary)
        assert lifecycle is not None
        self.assertTrue(lifecycle.all_passed)

        trials = [
            {"scenario": "perturbation", "arm": "off", "latency_p99_ms": 100.0},
            {"scenario": "perturbation", "arm": "off", "latency_p99_ms": 101.0},
            {"scenario": "perturbation", "arm": "off", "latency_p99_ms": 99.0},
            {"scenario": "perturbation", "arm": "5s", "latency_p99_ms": 100.2},
            {"scenario": "perturbation", "arm": "5s", "latency_p99_ms": 100.8},
            {"scenario": "perturbation", "arm": "5s", "latency_p99_ms": 99.6},
            {"scenario": "fidelity", "interval_s": 30, "load_mode": "steady", "job_id": "201", "energy_err_pct": -3.2},
            {
                "scenario": "blackout",
                "interval_s": 5,
                "inject_blackout_s": 30,
                "job_id": "301",
                "truth_energy_j": 15000.0,
                "manual_naive": {"energy_j": 18500.0, "observed_s": 100.0, "uncovered_s": 0.0},
                "manual_gap_aware": {"energy_j": 11500.0, "observed_s": 70.0, "uncovered_s": 30.0},
            },
            {"scenario": "portability", "block": 1, "backend": "pyxis", "job_id": "401"},
            {"scenario": "portability", "block": 1, "backend": "apptainer", "job_id": "402"},
            {"scenario": "portability", "block": 2, "backend": "apptainer", "job_id": "403"},
            {"scenario": "portability", "block": 2, "backend": "pyxis", "job_id": "404"},
            {"scenario": "phase-eval", "duration_tier": "short", "serving_mode": "cuda_graph", "job_id": "501", "env": {"LM_EVAL_LIMIT": "16"}},
            {"scenario": "phase-eval", "duration_tier": "short", "serving_mode": "enforce_eager", "job_id": "502", "env": {"LM_EVAL_LIMIT": "16"}},
        ]
        stats_by_job = {
            "201": {
                "summary": {"wall_seconds": 130.0, "observed_seconds": 129.0, "uncovered_seconds": 1.0, "coverage_ratio": 0.9923},
                "sampling_adequacy": {"tier": "coarse", "sample_count": 6, "too_few_samples": True, "blocks_energy_comparison": True, "warning": "Only 6 samples"},
            },
            "301": {
                "summary": {"wall_seconds": 100.0, "observed_seconds": 70.0, "uncovered_seconds": 30.0, "coverage_ratio": 0.70, "gpu_energy_joules": 11200.0}
            },
            "401": {"summary": {"wall_seconds": 120.0, "gpu_energy_joules": 20000.0}, "phases": {"phases": [{"name": "model_load", "duration_seconds": 55.0, "gpu_energy_joules": 4500.0}, {"name": "eval", "duration_seconds": 50.0, "gpu_energy_joules": 14000.0}]}},
            "402": {"summary": {"wall_seconds": 105.0, "gpu_energy_joules": 17500.0}, "phases": {"phases": [{"name": "model_load", "duration_seconds": 40.0, "gpu_energy_joules": 2000.0}, {"name": "eval", "duration_seconds": 51.0, "gpu_energy_joules": 14100.0}]}},
            "403": {"summary": {"wall_seconds": 106.0, "gpu_energy_joules": 17600.0}, "phases": {"phases": [{"name": "model_load", "duration_seconds": 41.0, "gpu_energy_joules": 2100.0}, {"name": "eval", "duration_seconds": 51.5, "gpu_energy_joules": 14150.0}]}},
            "404": {"summary": {"wall_seconds": 121.0, "gpu_energy_joules": 20100.0}, "phases": {"phases": [{"name": "model_load", "duration_seconds": 56.0, "gpu_energy_joules": 4600.0}, {"name": "eval", "duration_seconds": 50.5, "gpu_energy_joules": 14050.0}]}},
            "501": {"summary": {"wall_seconds": 120.0, "gpu_energy_joules": 24000.0}, "phases": {"phases": [{"name": "model_load", "duration_seconds": 50.0}, {"name": "eval", "duration_seconds": 60.0, "gpu_energy_joules": 15000.0}]}},
            "502": {"summary": {"wall_seconds": 110.0, "gpu_energy_joules": 21000.0}, "phases": {"phases": [{"name": "model_load", "duration_seconds": 25.0}, {"name": "eval", "duration_seconds": 75.0, "gpu_energy_joules": 18000.0}]}},
        }

        inputs = AnalysisInputs(
            stats_by_job=stats_by_job,
            report_inclusions={"301": {"job_id": "301", "included_by_default": False}},
            lifecycle_summary=lifecycle,
            canary_audit={
                "one_byte_tamper_rejected": True,
                "single_field_spec_drift_detected": True,
                "ro_crate_valid": True,
                "in_policy_detected": 15,
                "in_policy_injected": 15,
                "documented_boundaries": {
                    "short_env_value_lt8_preserved": True,
                    "opt_in_include_artifacts_preserved": True,
                },
            },
        )
        t1 = analyze_perturbation_and_fidelity(trials, inputs)
        port = analyze_portability(trials, stats_by_job=stats_by_job)
        self.assertIsInstance(t1, Table1Result)
        self.assertIsInstance(port, PortabilityResult)

        t2_inputs = AnalysisInputs(
            stats_by_job=inputs.stats_by_job,
            report_inclusions=inputs.report_inclusions,
            lifecycle_summary=inputs.lifecycle_summary,
            canary_audit=inputs.canary_audit,
            portability=port,
        )
        t2 = analyze_blackout_and_integrity(trials, t2_inputs)
        self.assertIsInstance(t2, Table2Result)
        self.assertIsInstance(t2.group_a[0], UndersampledRow)
        self.assertIsInstance(t2.group_a[1], BlackoutRow)
        self.assertEqual(len(t2.group_c), 4)

        pe_coll = collect_phase_eval_cell(
            [trials[-2]], tier="short", mode="cuda_graph", stats_by_job=stats_by_job
        )
        self.assertIsInstance(pe_coll, PhaseEvalCellCollection)
        self.assertEqual(pe_coll.effective_limit, 16)
        self.assertEqual(len(pe_coll.whole_j_per_sample), 1)

        pe = analyze_phase_eval(trials, stats_by_job=stats_by_job)
        self.assertIsInstance(pe, PhaseEvalResult)

        # Renderers accept dataclasses directly and match dict-rendered output identically.
        self.assertEqual(render_table1_markdown(t1), render_table1_markdown(t1.to_dict()))
        self.assertEqual(render_table1_latex(t1), render_table1_latex(t1.to_dict()))
        self.assertEqual(render_table2_markdown(t2), render_table2_markdown(t2.to_dict()))
        self.assertEqual(render_table2_latex(t2), render_table2_latex(t2.to_dict()))
        self.assertEqual(
            render_paper_macros(t1, t2, pe, portability=port, lifecycle_summary=lifecycle),
            render_paper_macros(
                t1.to_dict(),
                t2.to_dict(),
                pe.to_dict(),
                portability=port.to_dict() if port else None,
                lifecycle_summary=lifecycle.to_dict(),
            ),
        )


if __name__ == "__main__":
    unittest.main()
