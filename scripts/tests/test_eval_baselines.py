import io
import itertools
import json
import os
import signal
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

SCRIPTS_DIR = Path(__file__).resolve().parents[1]
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import eval_baselines  # noqa: E402  # standalone scripts directory added to sys.path above


class EvalBaselinesTests(unittest.TestCase):
    def test_load_transition_blackout_identity(self):
        # Blackout of B=100s from t=10 to t=110 where a 250W claim ends 90% through
        # the blackout (at t=100) and drops to 25W idle.
        # Truth over the blackout [10, 110]: 90*250 + 10*25 = 22750 J (227.5 * B).
        # Textbook trapezoid across [10, 110] (250W -> 25W): 0.5*(250+25)*100 = 13750 J (137.5 * B).
        truth = eval_baselines.analytic_truth(
            10.0,
            110.0,
            [(10.0, 100.0)],
            gpu_count=1,
            active_power_w=250.0,
            idle_power_w=25.0,
        )
        self.assertEqual(truth["energy_j"], 22750.0)
        self.assertEqual(truth["idle_gpu_s"], 10.0)

        samples = [
            eval_baselines.GpuSample(ts=10.0, node="node2", device_id="GPU-0", util_gpu_pct=90.0, power_w=250.0),
            eval_baselines.GpuSample(ts=110.0, node="node2", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
        ]
        naive = eval_baselines.analyze_manual_naive(samples)
        self.assertEqual(naive["energy_j"], 13750.0)
        self.assertEqual(naive["uncovered_s"], 0.0)
        self.assertFalse(naive["degraded"])

        gap_aware = eval_baselines.analyze_manual_gap_aware(samples, expected_interval_s=5.0)
        self.assertEqual(gap_aware["energy_j"], 0.0)
        self.assertEqual(gap_aware["uncovered_s"], 100.0)
        self.assertTrue(gap_aware["degraded"])
        self.assertFalse(gap_aware["coverage_proof_sealed"])

    def test_missing_second_node_triggers_naive_false_positive_idle_alert(self):
        # Batch node (node1) is idle for 12s while node2 is missing from the local CSV stream.
        samples = [
            eval_baselines.GpuSample(ts=float(t), node="node1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0)
            for t in (0, 2, 4, 6, 8, 10, 12)
        ]
        naive = eval_baselines.analyze_manual_naive(samples, watchdog_window_s=10.0)
        self.assertTrue(naive["idle_alert_triggered"])
        self.assertEqual(naive["observed_nodes"], 1)
        self.assertEqual(naive["idle_gpu_s"], 12.0)

    def test_csv_jsonl_and_simgpu_ref_logger_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            csv_path = root / "manual.csv"
            csv_path.write_text(
                "timestamp, index, uuid, utilization.gpu, power.draw\n"
                "2026/12/10 10:00:00.000, 0, GPU-0, 90, 250.00\n"
                "2026/12/10 10:00:05.000, 0, GPU-0, 90, 250.00\n",
                encoding="utf-8",
            )
            csv_samples = eval_baselines.load_nvidia_smi_csv(csv_path)
            self.assertEqual(len(csv_samples), 2)
            self.assertEqual(eval_baselines.analyze_manual_naive(csv_samples)["energy_j"], 1250.0)

            jsonl_path = root / "gpu.jsonl"
            jsonl_path.write_text(
                json.dumps({
                    "sampled_at": "2026-12-10T10:00:00Z",
                    "node": "node2",
                    "uuid": "GPU-0",
                    "utilization_gpu": "0",
                    "power_draw_w": "25.0",
                })
                + "\n"
                + json.dumps({
                    "sampled_at": "2026-12-10T10:00:00Z",
                    "node": "node2",
                    "device_kind": "mig",
                    "uuid": "MIG-0",
                    "utilization_gpu": "0",
                    "power_draw_w": "25.0",
                })
                + "\nnot-json\n",
                encoding="utf-8",
            )
            jsonl_samples = eval_baselines.load_gpu_jsonl(jsonl_path)
            self.assertEqual(len(jsonl_samples), 1)
            self.assertEqual(jsonl_samples[0].power_w, 25.0)

            ref_out = root / "nvml_ref.jsonl"
            rc = eval_baselines.run_nvml_ref_logger(
                ref_out,
                interval_s=0.05,
                duration_s=0.12,
                simgpu_claims_dir=root / "empty-claims",
                simgpu_count=1,
            )
            self.assertEqual(rc, 0)
            rows = [json.loads(line) for line in ref_out.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertGreaterEqual(len(rows), 2)
            self.assertEqual(rows[0]["source"], "simgpu_claims")
            self.assertEqual(rows[0]["power_mw"], 25000)

    def test_nvml_ref_duration_none_respects_interval_above_quarter_second(self):
        # Regression test: duration_s=None with interval_s=1.0 must sleep in <=0.25s chunks
        # until next_tick instead of emitting a sample every 0.25s (4 Hz).
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            ref_out = root / "nvml_ref.jsonl"
            now = [100.0]
            sleeps: list[float] = []
            signaled = [False]

            def fake_monotonic() -> float:
                return now[0]

            def fake_sleep(dt: float) -> None:
                sleeps.append(dt)
                now[0] += dt
                if not signaled[0] and now[0] >= 102.5:
                    signaled[0] = True
                    os.kill(os.getpid(), signal.SIGTERM)

            with (
                mock.patch.object(eval_baselines.time, "monotonic", side_effect=fake_monotonic),
                mock.patch.object(eval_baselines.time, "sleep", side_effect=fake_sleep),
            ):
                rc = eval_baselines.run_nvml_ref_logger(
                    ref_out,
                    interval_s=1.0,
                    duration_s=None,
                    simgpu_claims_dir=root / "empty-claims",
                    simgpu_count=1,
                )

            self.assertEqual(rc, 0)
            rows = [json.loads(line) for line in ref_out.read_text(encoding="utf-8").splitlines() if line.strip()]
            self.assertEqual([r["monotonic_s"] for r in rows], [0.0, 1.0, 2.0])
            self.assertTrue(sleeps)
            self.assertTrue(all(dt <= 0.25 + 1e-9 for dt in sleeps), sleeps)

    def test_manual_gap_aware_device_order_permutation_invariance(self):
        dev_a = [
            eval_baselines.GpuSample(ts=float(t), node="node1", device_id="GPU-0", util_gpu_pct=90.0, power_w=250.0)
            for t in (0, 2, 4, 6, 8, 10)
        ]
        dev_b = [
            eval_baselines.GpuSample(ts=0.0, node="node2", device_id="GPU-0", util_gpu_pct=90.0, power_w=250.0),
            eval_baselines.GpuSample(ts=2.0, node="node2", device_id="GPU-0", util_gpu_pct=90.0, power_w=250.0),
            eval_baselines.GpuSample(ts=10.0, node="node2", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
        ]
        dev_c = [
            eval_baselines.GpuSample(ts=float(t), node="node2", device_id="GPU-1", util_gpu_pct=0.0, power_w=25.0)
            for t in (0, 2, 4)
        ]

        baseline_gap = None
        baseline_naive = None
        for perm in itertools.permutations((dev_a, dev_b, dev_c)):
            ordered_samples = [sample for group in perm for sample in group]
            for variant in (
                ordered_samples,
                list(reversed(ordered_samples)),
                sorted(ordered_samples, key=lambda s: (s.ts, s.device_id, s.node)),
            ):
                gap_res = eval_baselines.analyze_manual_gap_aware(variant, expected_interval_s=2.0)
                naive_res = eval_baselines.analyze_manual_naive(variant)
                if baseline_gap is None:
                    baseline_gap = gap_res
                    baseline_naive = naive_res
                else:
                    self.assertEqual(gap_res, baseline_gap)
                    self.assertEqual(naive_res, baseline_naive)

        assert baseline_gap is not None
        # Device A: obs=10, unc=0; Device B: obs=2, unc=8 (1 gap); Device C: obs=4, unc=6 (tail).
        self.assertEqual(baseline_gap["observed_nodes"], 2)
        self.assertEqual(baseline_gap["device_count"], 3)
        self.assertEqual(baseline_gap["observed_s"], 5.33)
        self.assertEqual(baseline_gap["uncovered_s"], 4.67)
        self.assertEqual(baseline_gap["gap_count"], 1)
        self.assertTrue(baseline_gap["degraded"])

    def test_compare_reports_extracts_watchdog_observations(self):
        samples = [
            eval_baselines.GpuSample(ts=0.0, node="node1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
            eval_baselines.GpuSample(ts=2.0, node="node1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
        ]
        warn_obs = {
            "resource": "gpu",
            "status": "warning",
            "classification": "idle",
            "message": "GPU sustained idle",
        }
        ok_obs = {
            "resource": "cpu",
            "status": "ok",
            "classification": "active",
            "message": "CPU active",
        }
        stats_with_warn = {
            "summary": {"wall_seconds": 2.0},
            "sampler": {"collectors": []},
            "watchdog": {
                "enabled": True,
                "status": "warning",
                "observations": [ok_obs, warn_obs],
            },
        }
        report = eval_baselines.compare_reports(
            samples=samples,
            expected_interval_s=2.0,
            hpc_stats_json=stats_with_warn,
        )
        self.assertEqual(report["hpc_compose"]["watchdog_warnings"], [warn_obs])

        stats_without_warn = {
            "summary": {"wall_seconds": 2.0},
            "sampler": {"collectors": []},
            "watchdog": {
                "enabled": True,
                "status": "unavailable",
                "observations": [
                    {"resource": "gpu", "status": "unavailable", "classification": "no_samples"},
                    ok_obs,
                ],
            },
        }
        clean_report = eval_baselines.compare_reports(
            samples=samples,
            expected_interval_s=2.0,
            hpc_stats_json=stats_without_warn,
        )
        self.assertEqual(clean_report["hpc_compose"]["watchdog_warnings"], [])

    def test_manual_gap_aware_unobserved_tail_marks_degraded(self):
        samples = [
            eval_baselines.GpuSample(ts=float(t), node="node2", device_id="GPU-0", util_gpu_pct=90.0, power_w=250.0)
            for t in (0, 2, 4)
        ]
        with_tail = eval_baselines.analyze_manual_gap_aware(
            samples,
            expected_interval_s=2.0,
            wall_s=10.0,
        )
        self.assertEqual(with_tail["gap_count"], 0)
        self.assertEqual(with_tail["observed_s"], 4.0)
        self.assertEqual(with_tail["uncovered_s"], 6.0)
        self.assertTrue(with_tail["degraded"])

        no_tail = eval_baselines.analyze_manual_gap_aware(
            samples,
            expected_interval_s=2.0,
            wall_s=4.0,
        )
        self.assertEqual(no_tail["gap_count"], 0)
        self.assertEqual(no_tail["observed_s"], 4.0)
        self.assertEqual(no_tail["uncovered_s"], 0.0)
        self.assertFalse(no_tail["degraded"])

        epoch_samples = [
            eval_baselines.GpuSample(
                ts=1796969140.1 + i * 2.0,
                node="node2",
                device_id="GPU-0",
                util_gpu_pct=90.0,
                power_w=250.0,
            )
            for i in range(6)
        ]
        epoch_res = eval_baselines.analyze_manual_gap_aware(epoch_samples, expected_interval_s=2.0)
        self.assertEqual(epoch_res["uncovered_s"], 0.0)
        self.assertFalse(epoch_res["degraded"])

    def test_compare_cli_requires_mutually_exclusive_sample_input(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            csv_path = root / "manual.csv"
            csv_path.write_text(
                "2026/12/10 10:00:00.000, 0, GPU-0, 90, 250.00\n"
                "2026/12/10 10:00:02.000, 0, GPU-0, 90, 250.00\n",
                encoding="utf-8",
            )
            jsonl_path = root / "gpu.jsonl"
            jsonl_path.write_text(
                json.dumps({
                    "sampled_at": "2026-12-10T10:00:00Z",
                    "node": "node2",
                    "uuid": "GPU-0",
                    "utilization_gpu": "90",
                    "power_draw_w": "250.0",
                })
                + "\n"
                + json.dumps({
                    "sampled_at": "2026-12-10T10:00:02Z",
                    "node": "node2",
                    "uuid": "GPU-0",
                    "utilization_gpu": "90",
                    "power_draw_w": "250.0",
                })
                + "\n",
                encoding="utf-8",
            )
            out_path = root / "compare.json"

            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as both_err:
                eval_baselines.main([
                    "compare",
                    "--manual-csv",
                    str(csv_path),
                    "--gpu-jsonl",
                    str(jsonl_path),
                    "--out",
                    str(out_path),
                ])
            self.assertEqual(both_err.exception.code, 2)

            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as neither_err:
                eval_baselines.main(["compare", "--out", str(out_path)])
            self.assertEqual(neither_err.exception.code, 2)

            rc_csv = eval_baselines.main(["compare", "--manual-csv", str(csv_path), "--out", str(out_path)])
            self.assertEqual(rc_csv, 0)
            self.assertEqual(json.loads(out_path.read_text(encoding="utf-8"))["manual_naive"]["energy_j"], 500.0)

            rc_jsonl = eval_baselines.main(["compare", "--gpu-jsonl", str(jsonl_path), "--out", str(out_path)])
            self.assertEqual(rc_jsonl, 0)
            self.assertEqual(json.loads(out_path.read_text(encoding="utf-8"))["manual_naive"]["energy_j"], 500.0)

    def test_simgpu_claims_reader_tolerates_vanishing_claim_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            claims_dir = Path(tmp)
            claim = claims_dir / str(os.getpid())
            claim.write_text("0 4096 90\n", encoding="utf-8")

            orig_is_dir = Path.is_dir

            def fake_is_dir(path_self: Path) -> bool:
                if str(path_self) == f"/proc/{os.getpid()}":
                    return True
                return orig_is_dir(path_self)

            with (
                mock.patch.object(Path, "is_dir", fake_is_dir),
                mock.patch.object(Path, "read_text", side_effect=FileNotFoundError("vanished")),
            ):
                rows = eval_baselines._read_simgpu_claims_power(claims_dir, gpu_count=1)

            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0][2], 0.0)
            self.assertEqual(rows[0][3], eval_baselines.DEFAULT_IDLE_POWER_W)

    def test_naive_nvidia_smi_timestamp_respects_timezone_alignment(self):
        import datetime as dt

        cet = dt.timezone(dt.timedelta(hours=1))
        ts_cet = eval_baselines.parse_timestamp_seconds("2026/12/15 13:00:00.000", naive_tz=cet)
        ts_utc_iso = eval_baselines.parse_timestamp_seconds("2026-12-15T12:00:00Z", naive_tz=cet)
        ts_utc_naive = eval_baselines.parse_timestamp_seconds(
            "2026/12/15 12:00:00.000", naive_tz=dt.UTC
        )
        self.assertEqual(ts_cet, ts_utc_iso)
        self.assertEqual(ts_utc_naive, ts_utc_iso)

    def test_gap_aware_watchdog_resets_idle_streak_across_blackout_gap(self):
        # 6s idle, then 30s blackout gap, then 6s idle -> naive bridges to 42s (>=15s alert),
        # while gap-aware resets streak across the gap (max continuous idle = 6s < 15s -> no alert).
        samples = [
            eval_baselines.GpuSample(ts=0.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
            eval_baselines.GpuSample(ts=3.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
            eval_baselines.GpuSample(ts=6.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
            eval_baselines.GpuSample(ts=36.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
            eval_baselines.GpuSample(ts=39.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
            eval_baselines.GpuSample(ts=42.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
        ]
        naive = eval_baselines.analyze_manual_naive(samples, watchdog_window_s=15.0)
        gap_aware = eval_baselines.analyze_manual_gap_aware(
            samples, expected_interval_s=3.0, watchdog_window_s=15.0
        )
        self.assertTrue(naive["idle_alert_triggered"])
        self.assertFalse(gap_aware["idle_alert_triggered"])

    def test_score_validity_rule_and_nvml_ref_summary(self):
        # Truth=10000 J with 30s injected gap: naive over-reports & discloses 0s;
        # careful gap-aware script passes bound, disclosure, AND 95% coverage gating (< 0.95);
        # hpc-compose passes all 3 ONLY when observed excluded in report.html run_inclusions.
        naive_score = eval_baselines.score_validity_rule(
            truth_energy_j=10000.0,
            reported={"energy_j": 11500.0, "observed_s": 90.0, "uncovered_s": 0.0},
            injected_gap_s=30.0,
            expected_interval_s=1.0,
            excluded_by_pipeline=False,
        )
        self.assertFalse(naive_score["bound_sound"])
        self.assertFalse(naive_score["disclosure_accurate"])
        self.assertFalse(naive_score["gated_excluded"])

        careful_outage_rep = {"energy_j": 7500.0, "observed_s": 60.0, "uncovered_s": 30.0}
        self.assertTrue(eval_baselines.careful_manual_excluded(careful_outage_rep))
        gap_score = eval_baselines.score_validity_rule(
            truth_energy_j=10000.0,
            reported=careful_outage_rep,
            injected_gap_s=30.0,
            expected_interval_s=1.0,
            excluded_by_pipeline=eval_baselines.careful_manual_excluded(careful_outage_rep),
        )
        self.assertTrue(gap_score["bound_sound"])
        self.assertTrue(gap_score["disclosure_accurate"])
        self.assertTrue(gap_score["gated_excluded"])
        self.assertTrue(gap_score["all_passed"])

        # High-uptime undersampled run (99.2% >= 95%) passes careful 95% rule (NOT excluded).
        self.assertFalse(eval_baselines.careful_manual_excluded({"coverage_ratio": 0.9924}))
        self.assertIsNone(eval_baselines.careful_manual_excluded({"energy_j": 5000.0}))

        # End-to-end compare_reports applies 95% rule to manual_gap_aware (no hardcoded False)
        # while keeping manual_naive un-gated.
        outage_samples = [
            eval_baselines.GpuSample(ts=0.0, node="n1", device_id="GPU-0", util_gpu_pct=90.0, power_w=250.0),
            eval_baselines.GpuSample(ts=10.0, node="n1", device_id="GPU-0", util_gpu_pct=90.0, power_w=250.0),
            eval_baselines.GpuSample(ts=40.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
            eval_baselines.GpuSample(ts=50.0, node="n1", device_id="GPU-0", util_gpu_pct=0.0, power_w=25.0),
        ]
        cmp_res = eval_baselines.compare_reports(
            samples=outage_samples,
            expected_interval_s=5.0,
            truth={"energy_j": 4500.0},
            injected_gap_s=30.0,
        )
        self.assertAlmostEqual(cmp_res["manual_gap_aware"]["coverage_ratio"], 0.4, places=4)
        self.assertFalse(cmp_res["validity_scores"]["manual_naive"]["gated_excluded"])
        self.assertTrue(cmp_res["validity_scores"]["manual_gap_aware"]["gated_excluded"])
        self.assertTrue(cmp_res["validity_scores"]["manual_gap_aware"]["all_passed"])

        hpc_unobserved_gate = eval_baselines.score_validity_rule(
            truth_energy_j=10000.0,
            reported={"energy_j": 7500.0, "observed_s": 60.0, "uncovered_s": 30.0, "coverage_ratio": 0.6667},
            injected_gap_s=30.0,
            expected_interval_s=5.0,
            excluded_by_pipeline=None,
        )
        self.assertFalse(hpc_unobserved_gate["gated_excluded"])
        self.assertFalse(hpc_unobserved_gate["gate_observed"])

        hpc_score = eval_baselines.score_validity_rule(
            truth_energy_j=10000.0,
            reported={"energy_j": 7500.0, "observed_s": 60.0, "uncovered_s": 30.0, "coverage_ratio": 0.6667},
            injected_gap_s=30.0,
            expected_interval_s=5.0,
            excluded_by_pipeline=True,
        )
        self.assertTrue(hpc_score["all_passed"])
        self.assertTrue(hpc_score["gate_observed"])

        with tempfile.TemporaryDirectory() as tmp:
            nvml_file = Path(tmp) / "nvml_ref.jsonl"
            rows = [
                {"ts_unix": 1000.0 + i, "gpu_index": 0, "source": "nvml", "total_energy_mj": 500000 + i * 200000}
                for i in range(6)
            ]
            nvml_file.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
            # Fractional window [1000.5, 1004.5] is 4.0 s @ 200 W = 800.0 J via edge interpolation.
            summary = eval_baselines.nvml_ref_summary(nvml_file, start_s=1000.5, end_s=1004.5)
            self.assertEqual(summary["energy_j"], 800.0)
            self.assertTrue(summary["edge_interpolated"])
            self.assertTrue(summary["smooth_1hz"])

            report_html = Path(tmp) / "report.html"
            report_html.write_text(
                '<html><script id="hpc-report-data" type="application/json">'
                '{"mode":"comparison","model":{"run_inclusions":[{"job_id":"301","included_by_default":false,"exclusion_reasons":["uptime < 95%"]}]}}'
                "</script></html>",
                encoding="utf-8",
            )
            inc = eval_baselines.extract_report_inclusions(report_html)
            self.assertIn("301", inc)
            self.assertFalse(inc["301"]["included_by_default"])


if __name__ == "__main__":
    unittest.main()
