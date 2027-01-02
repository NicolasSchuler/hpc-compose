"""Unit tests for scripts/benchmark/pilot_report.py."""

from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts" / "benchmark"))

import pilot_report  # noqa: E402  # benchmark scripts directory added to sys.path above


class PilotReportTests(unittest.TestCase):
    def test_dry_run_writes_expected_skeleton_and_prints_json(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "pilot_report.json"
            stdout = io.StringIO()
            with patch("sys.stdout", stdout):
                rc = pilot_report.main(
                    ["dry-run", "--out", str(out_path), "--hpc-bin", "/usr/bin/hpc-compose"]
                )
            self.assertEqual(rc, 0)
            saved = json.loads(out_path.read_text(encoding="utf-8"))
            printed = json.loads(stdout.getvalue())
            self.assertEqual(saved, printed)
            self.assertEqual(saved["mode"], "dry_run")
            self.assertEqual(saved["hpc_compose_bin"], "/usr/bin/hpc-compose")
            self.assertIn("sampler_tick_gate", saved["checks"])

    def test_now_ns_and_write_smoke_meta(self) -> None:
        stdout = io.StringIO()
        with patch("sys.stdout", stdout):
            rc = pilot_report.main(["now-ns"])
        self.assertEqual(rc, 0)
        self.assertGreater(int(stdout.getvalue().strip()), 0)

        with tempfile.TemporaryDirectory() as tmp:
            meta_path = Path(tmp) / "smoke_meta.json"
            rc = pilot_report.main(
                [
                    "write-smoke-meta",
                    "--label",
                    "vllm_phase_eval_smoke",
                    "--spec",
                    "vllm-phase-eval.yaml",
                    "--status",
                    "COMPLETED",
                    "--job-id",
                    "42",
                    "--final-state",
                    "COMPLETED",
                    "--stats-json",
                    "/tmp/stats.json",
                    "--out",
                    str(meta_path),
                ]
            )
            self.assertEqual(rc, 0)
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            self.assertEqual(meta["job_id"], "42")
            self.assertEqual(meta["status"], "COMPLETED")

    def test_summarize_aggregates_probes_cadence_and_recommends_1s_arm(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "out"
            out_dir.mkdir()
            submit_dir = root / "submit"
            jobs_dir = root / "scripts" / "benchmark" / "specs" / ".hpc-compose" / "jobs"
            metrics_dir = submit_dir / ".hpc-compose" / "205" / "metrics"
            jobs_dir.mkdir(parents=True)
            metrics_dir.mkdir(parents=True)

            (out_dir / "gpu_state.csv").write_text(
                "0, RTX 4090, 565.57, Enabled, 450.0, 2520, 10501, 35, 24564\n",
                encoding="utf-8",
            )
            (out_dir / "rapl_probe.json").write_text(
                json.dumps({"available": True, "energy_uj": 12345}),
                encoding="utf-8",
            )
            (out_dir / "acct_gather_energy_files.txt").write_text(
                "slurm-llnl /usr/lib/slurm/acct_gather_energy_gpu.so\n",
                encoding="utf-8",
            )
            (out_dir / "scontrol_energy.txt").write_text(
                "AcctGatherEnergyType = acct_gather_energy/gpu\n",
                encoding="utf-8",
            )
            (out_dir / "nvml_cadence_summary.json").write_text(
                json.dumps({"samples": 15, "dt_p95_s": 1.01}),
                encoding="utf-8",
            )
            (out_dir / "sampler_tick_ms.txt").write_text(
                "120\n140\n150\n180\n200\n",
                encoding="utf-8",
            )

            stats_path = out_dir / "vllm_phase_eval_smoke_stats.json"
            stats_path.write_text(
                json.dumps(
                    {
                        "summary": {"wall_seconds": 60.0, "coverage_ratio": 1.0},
                        "phases": {
                            "phases": [
                                {"name": "warmup", "sub_interval": False},
                                {"name": "eval", "sub_interval": True},
                            ],
                            "conservation": {"conserved_within_tolerance": True},
                        },
                        "app_metrics": [{"name": "tok_per_s", "value": 42.0}],
                    }
                ),
                encoding="utf-8",
            )
            (out_dir / "vllm_phase_eval_smoke_meta.json").write_text(
                json.dumps(
                    {
                        "label": "vllm_phase_eval_smoke",
                        "spec": "vllm-phase-eval.yaml",
                        "status": "COMPLETED",
                        "job_id": "205",
                        "final_state": "COMPLETED",
                        "stats_json": str(stats_path),
                    }
                ),
                encoding="utf-8",
            )
            (jobs_dir / "205.json").write_text(
                json.dumps({"submit_dir": str(submit_dir)}),
                encoding="utf-8",
            )
            (metrics_dir / "gpu.jsonl").write_text(
                "\n".join(
                    json.dumps({"sampled_at": f"2026-12-17T09:00:{sec:02d}Z"})
                    for sec in (0, 5, 10, 15)
                )
                + "\n",
                encoding="utf-8",
            )

            report = pilot_report.build_live_report(
                out_dir,
                hpc_version="hpc-compose 0.5.4",
                nvml_status="ok",
                repo_root=root,
                cwd=root,
            )
            checks = report["checks"]
            self.assertTrue(checks["persistence_mode"]["pass"])
            self.assertIsNone(checks["persistence_mode"]["remediation"])
            self.assertEqual(checks["acct_gather_energy_gpu"]["decision"], "include_in_fidelity")
            self.assertTrue(checks["sampler_tick_gate"]["safe_for_1s_arm"])
            self.assertEqual(
                checks["sampler_tick_gate"]["recommended_interval_arms"], ["1s", "5s", "30s"]
            )
            self.assertEqual(checks["vllm_phase_eval_smoke"]["in_job_gpu_dt_p95_s"], 5.0)
            self.assertEqual(checks["vllm_phase_eval_smoke"]["sub_interval_phases"], ["eval"])
            self.assertEqual(checks["apptainer_portability_smoke"]["status"], "skipped")

    def test_summarize_falls_back_to_2s_arm_on_slow_ticks_and_missing_plugin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            out_dir = root / "out"
            out_dir.mkdir()
            (out_dir / "gpu_state.csv").write_text(
                "0, RTX 4090, 565.57, Disabled, 450.0, 2520, 10501, 35, 24564\n",
                encoding="utf-8",
            )
            (out_dir / "rapl_probe.json").write_text("not-json", encoding="utf-8")
            (out_dir / "acct_gather_energy_files.txt").write_text("", encoding="utf-8")
            (out_dir / "scontrol_energy.txt").write_text("", encoding="utf-8")
            (out_dir / "sampler_tick_ms.txt").write_text("600\n750\n", encoding="utf-8")

            stdout = io.StringIO()
            with patch("sys.stdout", stdout):
                rc = pilot_report.main(
                    [
                        "summarize",
                        "--out-dir",
                        str(out_dir),
                        "--hpc-version",
                        "hpc-compose 0.5.4",
                        "--nvml-status",
                        "nvml_unavailable",
                        "--repo-root",
                        str(root),
                    ]
                )
            self.assertEqual(rc, 0)
            report = json.loads((out_dir / "pilot_report.json").read_text(encoding="utf-8"))
            self.assertFalse(report["checks"]["persistence_mode"]["pass"])
            self.assertEqual(
                report["checks"]["acct_gather_energy_gpu"]["decision"],
                "omit_missing_acct_gather_energy_gpu_plugin",
            )
            self.assertFalse(report["checks"]["sampler_tick_gate"]["safe_for_1s_arm"])
            self.assertEqual(
                report["checks"]["sampler_tick_gate"]["recommended_interval_arms"],
                ["2s", "5s", "30s"],
            )


if __name__ == "__main__":
    unittest.main()
