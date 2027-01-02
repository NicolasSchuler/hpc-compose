"""End-to-end tests for the benchmark pilot pre-check, runner, verifier, analyzer, and chart."""

from __future__ import annotations

import datetime as dt
import json
import re
import subprocess
import sys
import tempfile
import threading
import unittest
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
BENCHMARK_DIR = REPO_ROOT / "scripts" / "benchmark"
SPECS_DIR = BENCHMARK_DIR / "specs"
if str(BENCHMARK_DIR) not in sys.path:
    sys.path.insert(0, str(BENCHMARK_DIR))

import analyze_campaign  # noqa: E402  # standalone benchmark directory added to sys.path above
import load_generators  # noqa: E402  # standalone benchmark directory added to sys.path above
import plot_phase_breakdown  # noqa: E402  # standalone benchmark directory added to sys.path above
import run_campaign  # noqa: E402  # standalone benchmark directory added to sys.path above
import verify_integrity  # noqa: E402  # standalone benchmark directory added to sys.path above


class _MockOpenAiHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        _ = self.rfile.read(length)
        payload = json.dumps(
            {
                "id": "cmpl-test",
                "choices": [{"text": "ok"}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 16, "total_tokens": 26},
            }
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        return


class BenchmarkHarnessTests(unittest.TestCase):
    def test_all_specs_and_overlays_validate_and_render_with_built_binary(self):
        bin_path = REPO_ROOT / "target" / "debug" / "hpc-compose"
        if not bin_path.is_file():
            self.skipTest("target/debug/hpc-compose not built")
        base_specs = [
            "perturbation-overhead.yaml",
            "perturbation-metrics-off.yaml",
            "energy-fidelity.yaml",
            "blackout-injection.yaml",
            "vllm-phase-eval.yaml",
            "apptainer-overlay.yaml",
        ]
        for name in base_specs:
            spec = SPECS_DIR / name
            val = subprocess.run([str(bin_path), "validate", "-f", str(spec)], capture_output=True, text=True, check=False)
            self.assertEqual(val.returncode, 0, f"validate failed for {name}: {val.stderr}")
            ren = subprocess.run([str(bin_path), "render", "-f", str(spec)], capture_output=True, text=True, check=False)
            self.assertEqual(ren.returncode, 0, f"render failed for {name}: {ren.stderr}")
            self.assertIn("#!/bin/bash", ren.stdout)

        for ov in ("interval-1s-overlay.yaml", "interval-2s-overlay.yaml", "interval-30s-overlay.yaml"):
            cmd = [
                str(bin_path),
                "validate",
                "-f",
                str(SPECS_DIR / "perturbation-overhead.yaml"),
                "-f",
                str(SPECS_DIR / ov),
            ]
            val = subprocess.run(cmd, capture_output=True, text=True, check=False)
            self.assertEqual(val.returncode, 0, f"overlay validate failed for {ov}: {val.stderr}")

    def test_open_loop_benchmark_records_percentiles_schedule_lag_and_app_metrics(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockOpenAiHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                out_dir = Path(tmp) / "out"
                app_metrics = Path(tmp) / "app_metrics.jsonl"
                summary = load_generators.run_open_loop_benchmark(
                    base_url=f"http://127.0.0.1:{port}/v1",
                    model="mock-model",
                    rate_rps=25.0,
                    warmup_s=0.1,
                    measure_s=0.4,
                    max_tokens=16,
                    seed=2027,
                    out_dir=out_dir,
                    app_metrics_file=app_metrics,
                )
                self.assertGreater(summary["measured_requests"], 0)
                self.assertEqual(summary["error_measured_requests"], 0)
                self.assertIsNotNone(summary["latency_p99_ms"])
                self.assertIsNotNone(summary["schedule_lag_p99_ms"])
                self.assertTrue((out_dir / "requests.jsonl").is_file())
                self.assertTrue((out_dir / "latency_summary.json").is_file())
                rows = [json.loads(line) for line in app_metrics.read_text(encoding="utf-8").splitlines() if line.strip()]
                names = {r["name"] for r in rows}
                self.assertIn("open_loop_p99_ms", names)
                self.assertIn("open_loop_tok_s", names)
        finally:
            server.shutdown()
            server.server_close()

    def test_gpu_load_simulate_only_blackout_flag_and_wrapper(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            flag = root / "blackout_flag" / "hang.flag"
            sched_path = root / "schedule.json"
            sched = load_generators.run_gpu_load(
                mode="transition",
                duration_s=0.35,
                transition_at_s=0.18,
                blackout_start_s=0.10,
                blackout_duration_s=0.14,
                hang_flag=flag,
                schedule_out=sched_path,
                simulate_only=True,
            )
            self.assertFalse(flag.exists())
            self.assertEqual(len(sched["blackouts"]), 1)
            self.assertGreater(sched["blackouts"][0]["duration_s"], 0.05)

            # Verify PATH-shadowed wrapper passes through when hang.flag is absent.
            fake_real = root / "real-nvidia-smi"
            fake_real.write_text("#!/usr/bin/env bash\necho REAL_NVSMI_OK\n", encoding="utf-8")
            fake_real.chmod(0o755)
            wrapper_dir = root / "fakebin"
            with mock.patch("shutil.which", return_value=str(fake_real)):
                wrapper = run_campaign._write_blackout_wrapper(wrapper_dir, flag)
            proc_ok = subprocess.run([str(wrapper)], capture_output=True, text=True, check=False)
            self.assertEqual(proc_ok.returncode, 0)
            self.assertIn("REAL_NVSMI_OK", proc_ok.stdout)

            # Verify job metadata directory resolution honors submit_dir in the job record.
            spec_dir = root / "specs"
            submit_dir = root / "submit_cwd"
            (spec_dir / ".hpc-compose" / "jobs").mkdir(parents=True)
            (submit_dir / ".hpc-compose" / "9001").mkdir(parents=True)
            (spec_dir / ".hpc-compose" / "jobs" / "9001.json").write_text(
                json.dumps({"submit_dir": str(submit_dir)}),
                encoding="utf-8",
            )
            resolved = run_campaign._resolve_job_metadata_dir(spec_dir / "blackout-injection.yaml", root, "9001")
            self.assertEqual(resolved, submit_dir / ".hpc-compose" / "9001")

    def test_sdiag_space_padded_format_reset_and_rapl_permission_safety(self):
        # Exact Slurm `sdiag` layout: space-padded 40-char RPC names before `( code)`.
        before = (
            "Data since Thu Dec 17 00:00:00 2026\n"
            "\tREQUEST_JOB_STEP_INFO                   ( 5003) count:10     ave_time:120    total_time:1200\n"
            "\tREQUEST_JOB_STEP_CREATE                 ( 5001) count:2      ave_time:200    total_time:400\n"
            "\tREQUEST_JOB_INFO                        ( 2003) count:50     ave_time:100    total_time:5000\n"
        )
        after = (
            "Data since Thu Dec 17 00:00:00 2026\n"
            "\tREQUEST_JOB_STEP_INFO                   ( 5003) count:45     ave_time:130    total_time:5850\n"
            "\tREQUEST_JOB_STEP_CREATE                 ( 5001) count:3      ave_time:250    total_time:750\n"
            "\tREQUEST_JOB_INFO                        ( 2003) count:70     ave_time:100    total_time:7000\n"
        )
        delta = load_generators.diff_sdiag(before, after, runner_squeue_polls=20)
        self.assertFalse(delta["counter_reset_detected"])
        self.assertEqual(delta["step_info_delta"], 35)
        self.assertEqual(delta["step_create_delta"], 1)
        self.assertEqual(delta["sampler_step_rpcs_delta"], 36)
        self.assertEqual(delta["total_rpc_count_delta"], 56)
        self.assertEqual(delta["net_rpc_count_delta"], 36)

        # Midnight UTC counter reset produces negative deltas and must be flagged.
        after_reset = (
            "Data since Fri Dec 18 00:00:00 2026\n"
            "\tREQUEST_JOB_STEP_INFO                   ( 5003) count:2      ave_time:100    total_time:200\n"
        )
        reset_delta = load_generators.diff_sdiag(before, after_reset)
        self.assertTrue(reset_delta["counter_reset_detected"])
        self.assertIsNone(reset_delta["net_rpc_count_delta"])

        # RAPL unreadable (Linux 5.10+ root-only) must degrade gracefully, never raise PermissionError.
        with tempfile.TemporaryDirectory() as tmp:
            zone = Path(tmp) / "intel-rapl:0"
            zone.mkdir()
            energy_file = zone / "energy_uj"
            energy_file.write_text("123456\n", encoding="utf-8")
            with mock.patch.object(Path, "read_text", side_effect=PermissionError("Permission denied")):
                res = load_generators.read_rapl_uj(zone)
            self.assertFalse(res["available"])
            self.assertIn("PermissionError", str(res["error"]))

            # Multi-wraparound periodic RAPL trace sums cleanly.
            trace = Path(tmp) / "rapl_trace.jsonl"
            rows = [
                {"available": True, "ts_unix": 100.0, "energy_uj": 8_000_000, "max_energy_range_uj": 10_000_000},
                {"available": True, "ts_unix": 105.0, "energy_uj": 3_000_000, "max_energy_range_uj": 10_000_000},
                {"available": True, "ts_unix": 110.0, "energy_uj": 1_000_000, "max_energy_range_uj": 10_000_000},
            ]
            trace.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
            # Wrap 1: (10-8)+3 = 5 J; Wrap 2: (10-3)+1 = 8 J -> total 13.0 J.
            self.assertEqual(load_generators.rapl_trace_energy_joules(trace), 13.0)

    def test_campaign_runner_dry_run_determinism_and_complete_block_balance(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rc1 = run_campaign.main(["--scenario", "all", "--dry-run", "--seed", "2027", "--out-dir", str(root / "a")])
            rc2 = run_campaign.main(["--scenario", "all", "--dry-run", "--seed", "2027", "--out-dir", str(root / "b")])
            self.assertEqual(rc1, 0)
            self.assertEqual(rc2, 0)
            m1 = json.loads((root / "a" / "campaign_manifest.json").read_text(encoding="utf-8"))
            m2 = json.loads((root / "b" / "campaign_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(m1, m2)

            # Verify every arm appears exactly once per randomized complete block.
            pert_blocks: dict[int, list[str]] = defaultdict(list)
            port_blocks: dict[int, list[str]] = defaultdict(list)
            for t in m1["trials"]:
                if t["scenario"] == "perturbation":
                    pert_blocks[t["block"]].append(t["arm"])
                elif t["scenario"] == "portability":
                    port_blocks[t["block"]].append(t["backend"])
            self.assertEqual(len(pert_blocks), 5)
            for blk, arms in pert_blocks.items():
                self.assertEqual(sorted(arms), ["1s", "30s", "5s", "manual_loop", "off"], f"block {blk} unbalanced")

            # Portability defaults to 3 alternating blocks: P->A, A->P, P->A.
            self.assertEqual(len(port_blocks), 3)
            self.assertEqual(port_blocks[1], ["pyxis", "apptainer"])
            self.assertEqual(port_blocks[2], ["apptainer", "pyxis"])
            self.assertEqual(port_blocks[3], ["pyxis", "apptainer"])

    def test_breakeven_scenario_schedule_and_spec_budget_for_500_samples(self):
        spec_text = (SPECS_DIR / "vllm-phase-eval.yaml").read_text(encoding="utf-8")
        self.assertIn('time: "00:40:00"', spec_text)
        self.assertIn("expect: 25m", spec_text)

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            rc = run_campaign.main(["--scenarios", "breakeven", "--dry-run", "--out-dir", str(root / "be")])
            self.assertEqual(rc, 0)
            m = json.loads((root / "be" / "campaign_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(m["scenarios"], ["breakeven"])
            self.assertEqual(len(m["trials"]), 6)
            be_blocks: dict[int, list[str]] = defaultdict(list)
            for t in m["trials"]:
                self.assertEqual(t["scenario"], "breakeven")
                self.assertEqual(t["env"]["LM_EVAL_LIMIT"], "500")
                be_blocks[t["block"]].append(t["serving_mode"])
            self.assertEqual(be_blocks[1], ["cuda_graph", "enforce_eager"])
            self.assertEqual(be_blocks[2], ["enforce_eager", "cuda_graph"])
            self.assertEqual(be_blocks[3], ["cuda_graph", "enforce_eager"])

            # Targeted multi-scenario re-run via comma-separated `--scenarios`.
            rc2 = run_campaign.main(
                ["--scenarios", "breakeven,portability", "--dry-run", "--out-dir", str(root / "combo")]
            )
            self.assertEqual(rc2, 0)
            m2 = json.loads((root / "combo" / "campaign_manifest.json").read_text(encoding="utf-8"))
            self.assertEqual(m2["scenarios"], ["breakeven", "portability"])
            self.assertEqual(len(m2["trials"]), 12)

    def test_canary_audit_and_ro_crate_validator_against_built_binary(self):
        bin_path = REPO_ROOT / "target" / "debug" / "hpc-compose"
        if not bin_path.is_file():
            self.skipTest("target/debug/hpc-compose not built")
        res = verify_integrity.run_canary_and_tamper_audit(bin_path)
        self.assertTrue(res["verify_clean_passed"])
        self.assertTrue(res["ro_crate_valid"], res["ro_crate_report"])
        self.assertGreater(res["ro_crate_report"]["file_hashes_verified"], 0)
        self.assertTrue(res["required_files_present"], res["missing_expected_files"])
        self.assertEqual(res["in_policy_detected"], 15, res["in_policy_leaked"])
        self.assertTrue(res["documented_boundaries"]["short_env_value_lt8_preserved"])
        self.assertTrue(res["documented_boundaries"]["opt_in_include_artifacts_preserved"])
        self.assertTrue(res["one_byte_tamper_rejected"])
        self.assertEqual(res["tamper_exit_code"], 1)
        self.assertTrue(res["single_field_spec_drift_detected"])
        self.assertEqual(res["drift_exit_code"], 1)
        self.assertTrue(any(p.endswith("slurm.time") or p == "time" for p in res["drift_changed_paths"]))

    def test_post_trial_pipeline_feeds_analyzer_and_deterministic_chart_without_hand_injected_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            truth_dir = root / "truth"
            stats_dir = root / "stats"
            stats_dir.mkdir()

            trials: list[dict[str, object]] = []

            # 1. Perturbation trials: write realistic container results + sdiag_delta via post-trial collector.
            for idx, (arm, p99, step_rpcs) in enumerate(
                [
                    ("off", 100.0, 2), ("off", 101.0, 2), ("off", 99.0, 2),
                    ("5s", 100.4, 24), ("5s", 101.1, 26), ("5s", 99.9, 25),
                ],
                start=1,
            ):
                tid = f"pert-{idx}"
                jid = str(100 + idx)
                t_dir = truth_dir / tid
                t_dir.mkdir(parents=True)
                job_meta = root / "jobs_meta" / jid
                (job_meta / "results").mkdir(parents=True)
                (job_meta / "results" / "latency_summary.json").write_text(
                    json.dumps({"latency_p50_ms": 40.0, "latency_p99_ms": p99, "schedule_lag_p99_ms": 1.2}),
                    encoding="utf-8",
                )
                post = run_campaign.collect_and_score_trial_outputs(
                    {"trial_id": tid, "scenario": "perturbation", "arm": arm, "inject_blackout_s": None},
                    t_dir=t_dir,
                    job_metadata_dir=job_meta,
                )
                trials.append(
                    {
                        "trial_id": tid,
                        "scenario": "perturbation",
                        "arm": arm,
                        "job_id": jid,
                        "truth_subdir": tid,
                        "sdiag_delta": {"sampler_step_rpcs_delta": step_rpcs, "net_rpc_count_delta": step_rpcs + 5, "counter_reset_detected": False},
                        **post,
                    }
                )

            # 2. Blackout trial: write realistic gpu.jsonl, nvml_ref.jsonl, manual.csv -> post-trial collector -> analyzer!
            btid = "blackout-1"
            bjid = "301"
            bt_dir = truth_dir / btid
            bt_dir.mkdir(parents=True)
            b_meta = root / "jobs_meta" / bjid
            (b_meta / "metrics").mkdir(parents=True)
            (b_meta / "results").mkdir(parents=True)
            (b_meta / "results" / "schedule.json").write_text(json.dumps({"blackouts": [{"duration_s": 30.0}]}), encoding="utf-8")
            # gpu.jsonl from t=1700000000 to t=1700000090 with a 30s gap [30..60]
            gpu_ts = [0, 5, 10, 15, 20, 25, 30, 60, 65, 70, 75, 80, 85, 90]
            base_epoch = 1700000000
            (b_meta / "metrics" / "gpu.jsonl").write_text(
                "\n".join(
                    json.dumps(
                        {"sampled_at": dt.datetime.fromtimestamp(base_epoch + s, tz=dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")}
                    )
                    for s in gpu_ts
                )
                + "\n",
                encoding="utf-8",
            )
            # Transition active->idle EARLY in the 30s blackout [30..60] at t=35:
            # Truth in [0..90] = 35*300 + 55*50 = 13250 J;
            # Naive trapezoid across [30..60] = 30*300 + 0.5*(300+50)*30 + 30*50 = 15750 J (+2500 J over-report!)
            nvml_rows = []
            cum_mj = 1_000_000.0
            for s in range(-5, 96):
                nvml_rows.append({"ts_unix": float(base_epoch + s), "gpu_index": 0, "source": "nvml", "total_energy_mj": cum_mj})
                power_w = 300.0 if (0 <= s < 35) else 50.0
                cum_mj += power_w * 1000.0
            (bt_dir / "nvml_ref.jsonl").write_text("\n".join(json.dumps(r) for r in nvml_rows) + "\n", encoding="utf-8")

            # manual.csv at 1 Hz with the identical 30s outage [30..60]
            manual_lines = []
            for s in list(range(31)) + list(range(60, 91)):
                ts_str = dt.datetime.fromtimestamp(base_epoch + s, tz=dt.UTC).strftime("%Y/%m/%d %H:%M:%S.000")
                power_w = 300.0 if s < 35 else 50.0
                util = 95.0 if s < 35 else 0.0
                manual_lines.append(f"{ts_str}, 0, GPU-0, {util}, {power_w}")
            (bt_dir / "manual.csv").write_text("\n".join(manual_lines) + "\n", encoding="utf-8")

            b_post = run_campaign.collect_and_score_trial_outputs(
                {"trial_id": btid, "scenario": "blackout", "arm": "blackout_30s", "interval_s": 5, "inject_blackout_s": 30},
                t_dir=bt_dir,
                job_metadata_dir=b_meta,
                manual_interval_s=1.0,
            )
            self.assertTrue(b_post["blackout_observed_in_manual_csv"])
            self.assertAlmostEqual(b_post["truth_energy_j"], 13250.0, delta=5.0)
            self.assertIn("schedule.json", b_post["copied_results"])
            trials.append(
                {
                    "trial_id": btid,
                    "scenario": "blackout",
                    "arm": "blackout_30s",
                    "interval_s": 5,
                    "inject_blackout_s": 30,
                    "job_id": bjid,
                    "truth_subdir": btid,
                    **b_post,
                }
            )
            (stats_dir / f"stats_{bjid}.json").write_text(
                json.dumps(
                    {
                        "summary": {
                            "wall_seconds": 90.0,
                            "observed_seconds": 60.0,
                            "uncovered_seconds": 30.0,
                            "coverage_ratio": 0.6667,
                            "gpu_energy_joules": 10500.0,
                        }
                    }
                ),
                encoding="utf-8",
            )
            # Simulated real report.html carrying RunInclusionStatus excluding job 301 (<95% uptime).
            report_html = root / "report.html"
            report_html.write_text(
                '<html><script id="hpc-report-data" type="application/json">'
                '{"run_inclusions":[{"job_id":"301","included_by_default":false,"exclusion_reasons":["telemetry uptime 66.7% is below 95%"]}]}'
                "</script></html>",
                encoding="utf-8",
            )

            # 3. Phase-eval trials (4-digit J/sample values to stress-test Figure 2 callout box fit!)
            pe_specs = [
                ("401", "short", "cuda_graph", 16, 52.0, 12.0, 58.0, 3.0, 4.0, 2.0, 23200.0, 14800.0),
                ("402", "short", "cuda_graph", 16, 54.0, 12.0, 60.0, 3.0, 4.0, 2.0, 23800.0, 15100.0),
                ("403", "short", "cuda_graph", 16, 51.0, 12.0, 59.0, 2.5, 4.0, 2.0, 23000.0, 14900.0),
                ("404", "short", "enforce_eager", 16, 24.0, 12.0, 74.0, 5.0, 4.0, 2.0, 20600.0, 17400.0),
                ("405", "short", "enforce_eager", 16, 25.0, 12.0, 76.0, 5.5, 4.0, 2.0, 21000.0, 17800.0),
                ("406", "short", "enforce_eager", 16, 23.0, 12.0, 75.0, 4.5, 4.0, 2.0, 20400.0, 17500.0),
                ("407", "long", "cuda_graph", 64, 52.0, 12.0, 240.0, 8.0, 4.0, 3.0, 79000.0, 70000.0),
                ("408", "long", "cuda_graph", 64, 53.0, 12.0, 242.0, 8.0, 4.0, 3.0, 79500.0, 70500.0),
                ("409", "long", "cuda_graph", 64, 51.0, 12.0, 238.0, 7.5, 4.0, 3.0, 78500.0, 69500.0),
                ("410", "long", "enforce_eager", 64, 24.0, 12.0, 310.0, 12.0, 4.0, 3.0, 95000.0, 89000.0),
                ("411", "long", "enforce_eager", 64, 25.0, 12.0, 314.0, 12.0, 4.0, 3.0, 96000.0, 90000.0),
                ("412", "long", "enforce_eager", 64, 23.0, 12.0, 312.0, 11.5, 4.0, 3.0, 95500.0, 89500.0),
            ]
            for jid, tier, mode, lim, ml, wu, ev, ev_u, td, un, tot_j, ev_j in pe_specs:
                trials.append(
                    {
                        "trial_id": f"pe-{jid}",
                        "scenario": "phase-eval",
                        "duration_tier": tier,
                        "serving_mode": mode,
                        "job_id": jid,
                        "env": {"LM_EVAL_LIMIT": str(lim)},
                    }
                )
                (stats_dir / f"stats_{jid}.json").write_text(
                    json.dumps(
                        {
                            "summary": {
                                "wall_seconds": ml + wu + ev + td + un,
                                "gpu_energy_joules": tot_j,
                                "gpu_energy_wh": round(tot_j / 3600.0, 4),
                            },
                            "phases": {
                                "phases": [
                                    {"name": "model_load", "duration_seconds": ml, "undeclared_idle_gpu_seconds": 0.0, "gpu_energy_joules": 2500.0},
                                    {"name": "warmup", "duration_seconds": wu, "undeclared_idle_gpu_seconds": 0.0, "gpu_energy_joules": 1400.0},
                                    {"name": "eval", "duration_seconds": ev, "undeclared_idle_gpu_seconds": ev_u, "gpu_energy_joules": ev_j},
                                    {"name": "teardown", "duration_seconds": td, "undeclared_idle_gpu_seconds": 0.0, "gpu_energy_joules": 200.0},
                                    {"name": "(unattributed)", "duration_seconds": un, "undeclared_idle_gpu_seconds": 0.0, "gpu_energy_joules": 100.0},
                                ]
                            },
                        }
                    ),
                    encoding="utf-8",
                )

            manifest_path = root / "campaign_manifest.json"
            manifest_path.write_text(json.dumps({"trials": trials}), encoding="utf-8")
            lifecycle_path = root / "lifecycle.json"
            lifecycle_path.write_text(
                json.dumps([{"scenario": "2-node worker-2 blackout", "tier": "dev-cluster", "result": "degraded, lower-bound"}]),
                encoding="utf-8",
            )
            out_dir = root / "analysis"
            rc = analyze_campaign.main(
                [
                    "--manifest",
                    str(manifest_path),
                    "--stats-dir",
                    str(stats_dir),
                    "--truth-dir",
                    str(truth_dir),
                    "--report-html",
                    str(report_html),
                    "--lifecycle-json",
                    str(lifecycle_path),
                    "--out-dir",
                    str(out_dir),
                ]
            )
            self.assertEqual(rc, 0)
            t1 = json.loads((out_dir / "table1.json").read_text(encoding="utf-8"))
            t2 = json.loads((out_dir / "table2.json").read_text(encoding="utf-8"))
            pe = json.loads((out_dir / "phase_breakdown_data.json").read_text(encoding="utf-8"))
            macros = (out_dir / "paper_macros.tex").read_text(encoding="utf-8")

            self.assertEqual(len(t1["rows"]), 2)
            # Table 2 Group A: real report.html gate observed; naive fails B/D/G; careful ties hpc at 1/1 across B/D/G.
            row_a = t2["group_a"][0]
            self.assertEqual(row_a["gate_observed_count"], 1)
            self.assertEqual(row_a["naive"]["bound_sound"], "0/1")
            self.assertEqual(row_a["careful"]["bound_sound"], "1/1")
            self.assertEqual(row_a["careful"]["disclosure_accurate"], "1/1")
            self.assertEqual(row_a["careful"]["gated_excluded"], "1/1")
            self.assertEqual(row_a["hpc_compose"]["all_passed"], "1/1")
            t2_tex = (out_dir / "table2.tex").read_text(encoding="utf-8")
            t2_md = (out_dir / "table2.md").read_text(encoding="utf-8")
            self.assertIn("Careful (B/D/G)", t2_tex)
            self.assertIn("Careful (B/D/G)", t2_md)
            # Group B (simulated dev-cluster rows) is omitted from Table 2 while summary & macros are recorded.
            self.assertNotIn("2-node worker-2 blackout", t2_tex)
            self.assertNotIn("2-node worker-2 blackout", t2_md)
            self.assertEqual(t2["devcluster_lifecycle"]["drills_total"], 1)
            self.assertIn(r"\newcommand{\devclusterDrillsPassed}{1}", macros)

            # CI-verified within-tier ranking inversion on Short (Eager wins whole-job; CG wins eval-only), not on Long
            self.assertTrue(pe["rankings"]["short_ranking_inverted"])
            self.assertFalse(pe["rankings"]["long_ranking_inverted"])
            self.assertIn(r"\newcommand{\shortTierRankingInverted}{true}", macros)
            self.assertIn(r"\newcommand{\breakevenPredictedLowSamples}", macros)
            self.assertIn(r"\newcommand{\breakevenPredictedHighSamples}", macros)

            # Deterministic SVG
            svg_a = plot_phase_breakdown.render_phase_breakdown_svg(pe)
            svg_b = plot_phase_breakdown.render_phase_breakdown_svg(pe)
            self.assertEqual(svg_a, svg_b)
            self.assertIn("unattr-hatch", svg_a)
            self.assertIn("#007A59", svg_a)

    def test_table1_exact_manual_fidelity_span_and_sampling_adequacy_markers(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            truth_dir = root / "truth"
            stats_dir = root / "stats"
            stats_dir.mkdir()
            base_epoch = 1700001000
            trials: list[dict[str, object]] = []

            # 3 blocks x 2 modes x 3 intervals = 18 fidelity trials; add out-of-window spike at -0.5s/+0.5s
            # plus a deliberately wrong manual_baselines.json to prove strict [s0, s1] integration is used.
            jid_counter = 500
            for blk in (1, 2, 3):
                for mode in ("steady", "bursty"):
                    for iv in (1, 5, 30):
                        jid_counter += 1
                        jid = str(jid_counter)
                        tid = f"fidelity-b{blk}-{mode}-{iv}s"
                        sub = truth_dir / tid
                        sub.mkdir(parents=True)
                        win_start = float(base_epoch + 10)
                        win_end = float(base_epoch + 70)

                        # NVML ref at 1 Hz: steady=200 W inside [10, 70], bursty=150 W inside [10, 70],
                        # huge 1000 W spike at t=9 and t=71 (inside +/-1.0s padding, outside [win_start, win_end]).
                        nvml_rows = []
                        cum_mj = 500_000.0
                        true_p = 200.0 if mode == "steady" else 150.0
                        for sec in range(80):
                            nvml_rows.append(
                                {
                                    "ts_unix": float(base_epoch + sec),
                                    "gpu_index": 0,
                                    "source": "nvml",
                                    "total_energy_mj": cum_mj,
                                }
                            )
                            p_w = true_p if (10 <= sec < 70) else 1000.0
                            cum_mj += p_w * 1000.0
                        (sub / "nvml_ref.jsonl").write_text(
                            "\n".join(json.dumps(r) for r in nvml_rows) + "\n", encoding="utf-8"
                        )

                        # Manual CSV: +1.0% on steady (202 W), +0.5% on bursty (150.75 W) inside [10, 70],
                        # plus 1000 W rows at t=9.5 and t=70.5 (which +/-1s padding would include, strict clip excludes!).
                        man_p = 202.0 if mode == "steady" else 150.75
                        man_lines = []
                        for ts_off, pw in [(9.5, 1000.0), *[(float(s), man_p) for s in range(10, 71)], (70.5, 1000.0)]:
                            ts_dt = dt.datetime.fromtimestamp(base_epoch + ts_off, tz=dt.UTC)
                            ts_str = ts_dt.strftime("%Y/%m/%d %H:%M:%S.%f")[:-3]
                            man_lines.append(f"{ts_str}, 0, GPU-0, 90, {pw}")
                        (sub / "manual.csv").write_text("\n".join(man_lines) + "\n", encoding="utf-8")
                        # Bogus padded manual_baselines.json that must NOT be used for Table 1 fidelity.
                        (sub / "manual_baselines.json").write_text(
                            json.dumps({"manual_naive": {"energy_j": 999999.0}}), encoding="utf-8"
                        )

                        hpc_j = true_p * 60.0 * (0.94 if iv == 30 else 1.01)
                        adequacy = {
                            "tier": "coarse" if (iv == 30 or (iv == 5 and mode == "bursty")) else "good",
                            "sample_count": 6 if iv == 30 else (27 if iv == 5 else 120),
                            "interval_seconds": iv,
                            "too_few_samples": iv == 30,
                            "rapid_burst_aliasing": iv == 5 and mode == "bursty",
                            "warning": (
                                "Only 6 samples (every 30s)"
                                if iv == 30
                                else ("Utilization swung sharply (14 reversals)" if (iv == 5 and mode == "bursty") else None)
                            ),
                        }
                        (stats_dir / f"stats_{jid}.json").write_text(
                            json.dumps(
                                {
                                    "summary": {
                                        "wall_seconds": 60.0,
                                        "observed_seconds": 59.5,
                                        "uncovered_seconds": 0.5,
                                        "coverage_ratio": 0.9917,
                                        "gpu_energy_joules": hpc_j,
                                        "gpu_util_pct": {"sample_count": adequacy["sample_count"]},
                                    },
                                    "sampler": {"interval_seconds": iv},
                                    "sampling_adequacy": adequacy,
                                }
                            ),
                            encoding="utf-8",
                        )
                        trials.append(
                            {
                                "trial_id": tid,
                                "scenario": "fidelity",
                                "block": blk,
                                "arm": f"{mode}_{iv}s",
                                "load_mode": mode,
                                "interval_s": iv,
                                "job_id": jid,
                                "truth_subdir": tid,
                                "gpu_window_start_s": win_start,
                                "gpu_window_end_s": win_end,
                                "nvml_energy_j": true_p * 60.0,
                            }
                        )

            stats_by_job = {
                str(t["job_id"]): json.loads((stats_dir / f"stats_{t['job_id']}.json").read_text(encoding="utf-8"))
                for t in trials
            }
            t1 = analyze_campaign.analyze_perturbation_and_fidelity(
                trials, stats_by_job=stats_by_job, truth_dir=truth_dir
            )
            by_arm = {r["arm"]: r for r in t1["rows"]}
            self.assertIn("manual_loop", by_arm)
            ml = by_arm["manual_loop"]
            self.assertAlmostEqual(ml["steady_err_pct"]["mean"], 1.0, delta=0.05)
            self.assertAlmostEqual(ml["bursty_err_pct"]["mean"], 0.5, delta=0.05)
            self.assertEqual(ml["steady_err_pct"]["n_blocks"], 3)
            self.assertEqual(ml["steady_err_pct"]["n_trials"], 9)
            self.assertEqual(ml["bursty_err_pct"]["n_blocks"], 3)
            self.assertEqual(ml["bursty_err_pct"]["n_trials"], 9)

            self.assertEqual(by_arm["30s"]["steady_err_pct"]["warning_marker"], "†")
            self.assertEqual(by_arm["30s"]["bursty_err_pct"]["warning_marker"], "†")
            self.assertNotIn("warning_marker", by_arm["5s"]["steady_err_pct"])
            self.assertEqual(by_arm["5s"]["bursty_err_pct"]["warning_marker"], "‡")
            self.assertNotIn("warning_marker", by_arm["1s"]["bursty_err_pct"])
            self.assertIn("dagger", t1["warning_notes"])
            self.assertIn("ddagger", t1["warning_notes"])

            t1_tex = analyze_campaign.render_table1_latex(t1)
            t1_md = analyze_campaign.render_table1_markdown(t1)
            self.assertIn(r"\texttt{manual\_loop} & --- & $+1.0 \pm 0.0$ & $+0.5 \pm 0.0$", t1_tex)
            self.assertIn(r"^{\dagger}$", t1_tex)
            self.assertIn(r"^{\ddagger}$", t1_tex)
            self.assertIn("†", t1_md)
            self.assertIn("‡", t1_md)
            self.assertIn("Notes:", t1_md)

    def test_table2_undersampled_row1_fallback_keys_portability_breakeven_and_lifecycle_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            truth_dir = root / "truth"
            stats_dir = root / "stats"
            stats_dir.mkdir()
            trials: list[dict[str, object]] = []

            # 1. All 11 clean 30s undersampled runs: 6 fidelity (6 samples) + 5 perturbation (7 samples).
            u_ids = [str(600 + i) for i in range(6)] + [str(610 + i) for i in range(5)]
            for idx, jid in enumerate(u_ids):
                is_fid = idx < 6
                scount = 6 if is_fid else 7
                trials.append(
                    {
                        "trial_id": f"fidelity-b{(idx // 2) + 1}-30s-{idx}" if is_fid else f"perturbation-b{idx - 5}-30s",
                        "scenario": "fidelity" if is_fid else "perturbation",
                        "block": ((idx // 2) + 1) if is_fid else (idx - 5),
                        "arm": ("steady_30s" if idx % 2 == 0 else "bursty_30s") if is_fid else "30s",
                        "load_mode": ("steady" if idx % 2 == 0 else "bursty") if is_fid else None,
                        "metrics_enabled": True,
                        "interval_s": 30,
                        "job_id": jid,
                    }
                )
                (stats_dir / f"stats_{jid}.json").write_text(
                    json.dumps(
                        {
                            "summary": {
                                "wall_seconds": 132.0 if is_fid else 160.0,
                                "observed_seconds": 131.0 if is_fid else 159.0,
                                "uncovered_seconds": 1.0,
                                "coverage_ratio": 0.9924,
                                "gpu_energy_joules": 50000.0,
                                "gpu_util_pct": {"sample_count": scount},
                            },
                            "sampler": {"interval_seconds": 30},
                            "sampling_adequacy": {
                                "tier": "coarse",
                                "sample_count": scount,
                                "interval_seconds": 30,
                                "too_few_samples": True,
                                "rapid_burst_aliasing": False,
                                "warning": f"Only {scount} samples (every 30s)",
                            },
                        }
                    ),
                    encoding="utf-8",
                )

            # 2. One blackout trial omitting inline manual_naive/manual_gap_aware to test
            #    manual_baselines.json fallback with keys `manual_naive` and `manual_gap_aware`.
            b_sub = truth_dir / "blackout-b1-gap30s"
            b_sub.mkdir(parents=True)
            (b_sub / "nvml_truth_summary.json").write_text(json.dumps({"energy_j": 15000.0}), encoding="utf-8")
            (b_sub / "manual_baselines.json").write_text(
                json.dumps(
                    {
                        "manual_naive": {"energy_j": 18500.0, "observed_s": 100.0, "uncovered_s": 0.0},
                        "manual_gap_aware": {"energy_j": 11500.0, "observed_s": 70.0, "uncovered_s": 30.0},
                    }
                ),
                encoding="utf-8",
            )
            trials.append(
                {
                    "trial_id": "blackout-b1-gap30s",
                    "scenario": "blackout",
                    "interval_s": 5,
                    "inject_blackout_s": 30,
                    "job_id": "701",
                    "truth_subdir": "blackout-b1-gap30s",
                }
            )
            (stats_dir / "stats_701.json").write_text(
                json.dumps(
                    {
                        "summary": {
                            "wall_seconds": 100.0,
                            "observed_seconds": 70.0,
                            "uncovered_seconds": 30.0,
                            "coverage_ratio": 0.70,
                            "gpu_energy_joules": 11200.0,
                        }
                    }
                ),
                encoding="utf-8",
            )

            # 3. Three alternating portability blocks (P->A, A->P, P->A): startup differs, eval matches.
            port_plan = [
                (1, "pyxis", "801", 59.0, 4750.0, 51.0, 14200.0),
                (1, "apptainer", "802", 44.0, 2240.0, 52.0, 14250.0),
                (2, "apptainer", "803", 43.0, 2190.0, 52.5, 14320.0),
                (2, "pyxis", "804", 58.0, 4710.0, 51.5, 14180.0),
                (3, "pyxis", "805", 58.5, 4730.0, 51.0, 14210.0),
                (3, "apptainer", "806", 44.5, 2230.0, 52.0, 14290.0),
            ]
            for blk, backend, jid, ml_s, ml_j, ev_s, ev_j in port_plan:
                trials.append(
                    {
                        "trial_id": f"portability-b{blk}-{backend}",
                        "scenario": "portability",
                        "block": blk,
                        "arm": backend,
                        "backend": backend,
                        "job_id": jid,
                    }
                )
                (stats_dir / f"stats_{jid}.json").write_text(
                    json.dumps(
                        {
                            "summary": {"wall_seconds": ml_s + ev_s + 16.0, "gpu_energy_joules": ml_j + ev_j + 3000.0},
                            "phases": {
                                "phases": [
                                    {"name": "model_load", "duration_seconds": ml_s, "gpu_energy_joules": ml_j},
                                    {"name": "eval", "duration_seconds": ev_s, "gpu_energy_joules": ev_j},
                                ]
                            },
                        }
                    ),
                    encoding="utf-8",
                )

            # 4. Measured 500-sample breakeven trials (3 alternating blocks) where CUDA-graph wins whole-job.
            be_plan = [
                (1, "cuda_graph", "901", 58.0, 276000.0, 268000.0),
                (1, "enforce_eager", "902", 19.0, 284000.0, 280500.0),
                (2, "enforce_eager", "903", 19.0, 285000.0, 281400.0),
                (2, "cuda_graph", "904", 58.5, 276500.0, 268400.0),
                (3, "cuda_graph", "905", 58.0, 275800.0, 267800.0),
                (3, "enforce_eager", "906", 19.5, 284500.0, 280900.0),
            ]
            for blk, mode, jid, ml_s, tot_j, ev_j in be_plan:
                trials.append(
                    {
                        "trial_id": f"breakeven-b{blk}-{mode}",
                        "scenario": "breakeven",
                        "block": blk,
                        "serving_mode": mode,
                        "job_id": jid,
                        "env": {"LM_EVAL_LIMIT": "500"},
                    }
                )
                (stats_dir / f"stats_{jid}.json").write_text(
                    json.dumps(
                        {
                            "summary": {"wall_seconds": 1000.0, "gpu_energy_joules": tot_j, "gpu_energy_wh": tot_j / 3600.0},
                            "phases": {
                                "phases": [
                                    {"name": "model_load", "duration_seconds": ml_s, "gpu_energy_joules": 4700.0},
                                    {"name": "eval", "duration_seconds": 920.0, "gpu_energy_joules": ev_j},
                                ]
                            },
                        }
                    ),
                    encoding="utf-8",
                )

            # Embedded report.html with run_inclusions (blackout excluded; 30s runs have energy aggregate blocked).
            report_html = root / "report.html"
            report_html.write_text(
                '<html><script id="hpc-report-data" type="application/json">'
                + json.dumps(
                    {
                        "mode": "comparison",
                        "model": {
                            "run_inclusions": [
                                {"job_id": "701", "included_by_default": False, "exclusion_reasons": ["uptime < 95%"]},
                                *[{"job_id": jid, "included_by_default": True, "exclusion_reasons": []} for jid in u_ids],
                            ],
                            "aggregates": [
                                {
                                    "metric": "gpu_energy_wh",
                                    "comparable": False,
                                    "not_comparable_reason": "too few telemetry samples (6 samples, every 30s)",
                                }
                            ],
                        },
                    }
                )
                + "</script></html>",
                encoding="utf-8",
            )

            canary_path = root / "canary.json"
            canary_path.write_text(
                json.dumps(
                    {
                        "one_byte_tamper_rejected": True,
                        "single_field_spec_drift_detected": True,
                        "ro_crate_valid": True,
                        "in_policy_detected": 15,
                        "in_policy_injected": 15,
                        "documented_boundaries": {
                            "short_env_value_lt8_preserved": True,
                            "opt_in_include_artifacts_preserved": True,
                        },
                    }
                ),
                encoding="utf-8",
            )

            # Structured per-rep lifecycle JSON matching devcluster_eval_drills.sh schema.
            lifecycle_ok = {
                "tool_version": "hpc-compose 0.5.4",
                "reps": 2,
                "all_passed": True,
                "drills": [
                    {
                        "id": "load-blackout",
                        "scenario": "SimGPU blackout",
                        "passed_reps": 2,
                        "total_reps": 2,
                        "repetitions": [
                            {
                                "rep": 1,
                                "passed": True,
                                "truth_energy_j": 10000.0,
                                "manual_naive_energy_j": 12000.0,
                                "manual_naive_error_j": 2000.0,
                                "hpc_energy_j": 7500.0,
                                "hpc_uncovered_s": 12.0,
                                "hpc_coverage_ratio": 0.6,
                                "outage_excluded": True,
                            },
                            {
                                "rep": 2,
                                "passed": True,
                                "truth_energy_j": 10000.0,
                                "manual_naive_energy_j": 11900.0,
                                "manual_naive_error_j": 1900.0,
                                "hpc_energy_j": 7450.0,
                                "hpc_uncovered_s": 12.0,
                                "hpc_coverage_ratio": 0.6,
                                "outage_excluded": True,
                            },
                        ],
                    },
                    {
                        "id": "walltime-kill",
                        "scenario": "TIMEOUT reconciliation",
                        "passed_reps": 2,
                        "total_reps": 2,
                        "repetitions": [
                            {"rep": 1, "passed": True, "stale_active_services": 0, "verification_errors": 0},
                            {"rep": 2, "passed": True, "stale_active_services": 0, "verification_errors": 0},
                        ],
                    },
                ],
            }
            lifecycle_path = root / "lifecycle.json"
            lifecycle_path.write_text(json.dumps(lifecycle_ok), encoding="utf-8")

            manifest_path = root / "campaign_manifest.json"
            manifest_path.write_text(json.dumps({"trials": trials}), encoding="utf-8")
            out_dir = root / "out"

            rc = analyze_campaign.main(
                [
                    "--manifest", str(manifest_path),
                    "--stats-dir", str(stats_dir),
                    "--truth-dir", str(truth_dir),
                    "--report-html", str(report_html),
                    "--canary-audit-json", str(canary_path),
                    "--lifecycle-json", str(lifecycle_path),
                    "--out-dir", str(out_dir),
                ]
            )
            self.assertEqual(rc, 0)

            t2 = json.loads((out_dir / "table2.json").read_text(encoding="utf-8"))
            t2_tex = (out_dir / "table2.tex").read_text(encoding="utf-8")
            t2_md = (out_dir / "table2.md").read_text(encoding="utf-8")
            pe = json.loads((out_dir / "phase_breakdown_data.json").read_text(encoding="utf-8"))
            macros = (out_dir / "paper_macros.tex").read_text(encoding="utf-8")

            # Row 1: all 11 clean undersampled 30s runs (6-7 samples): Naive & Careful 0/11 gated, hpc-compose 11/11!
            row1 = t2["group_a"][0]
            self.assertEqual(row1["scenario"], "RTX 4090 30s undersampled (6-7 samples)")
            self.assertEqual(row1["n"], 11)
            self.assertEqual(row1["naive"]["gated_excluded"], "0/11")
            self.assertEqual(row1["careful"]["gated_excluded"], "0/11")
            self.assertEqual(row1["hpc_compose"]["disclosure_accurate"], "11/11")
            self.assertEqual(row1["hpc_compose"]["gated_excluded"], "11/11")
            self.assertIn("RTX 4090 30s undersampled (6--7 samples)", t2_tex)
            self.assertIn("RTX 4090 30s undersampled (6-7 samples)", t2_md)

            # Row 2: blackout fallback keys loaded `manual_naive` & `manual_gap_aware`, Careful ties hpc 1/1!
            row2 = t2["group_a"][1]
            self.assertEqual(row2["naive"]["bound_sound"], "0/1")
            self.assertEqual(row2["careful"]["all_passed"], "1/1")
            self.assertEqual(row2["hpc_compose"]["all_passed"], "1/1")

            # Portability 3x2 alternating: startup differs (+14.7s), eval matches (~-1s, -0.6%).
            port = t2["portability"]
            self.assertEqual(port["n_blocks"], 3)
            self.assertEqual(port["n_label"], "3x2")
            self.assertTrue(port["order_alternated"])
            self.assertGreater(port["deltas"]["model_load_s"]["delta"], 10.0)
            self.assertLess(abs(port["deltas"]["eval_j_pct"]), 2.0)
            self.assertIn("Pyxis vs. Apptainer (Pyxis $-$ Apptainer)", t2_tex)
            self.assertIn("Pyxis vs. Apptainer (Pyxis - Apptainer)", t2_md)
            self.assertIn("RO-Crate 1.1 (Process Run Crate 0.5) + SHA256SUMS", t2_tex)
            self.assertIn("RO-Crate 1.1 (Process Run Crate 0.5) + SHA256SUMS", t2_md)
            self.assertNotIn("SimGPU blackout", t2_tex)

            # Measured 500-sample breakeven & structured lifecycle macros (zero unescaped underscores!).
            self.assertTrue(pe["breakeven"]["measured"]["order_alternated"])
            self.assertTrue(pe["breakeven"]["measured"]["cuda_graph_wins_whole_job"])
            self.assertIn(r"\newcommand{\breakevenMeasuredSamples}{500}", macros)
            self.assertIn(r"\newcommand{\breakevenMeasuredWholeWinner}{CUDA-graph}", macros)
            for line in macros.splitlines():
                if line.lstrip().startswith("%"):
                    continue
                self.assertIsNone(re.search(r"(?<!\\)_", line), f"unescaped underscore in paper_macros.tex: {line}")
            self.assertIn(r"\newcommand{\portabilityBlocks}{3}", macros)
            self.assertIn(r"\newcommand{\devclusterDrillsPassed}{2}", macros)
            self.assertIn(r"\newcommand{\devclusterDrillsReps}{2}", macros)

            # Both conservation_diff_j and conservation_delta_j are accepted when within tolerance.
            for cons_key in ("conservation_diff_j", "conservation_delta_j"):
                lc_ok = analyze_campaign.validate_lifecycle_payload(
                    {
                        "reps": 1,
                        "all_passed": True,
                        "drills": [
                            {
                                "id": "semantic-phases",
                                "repetitions": [
                                    {
                                        "rep": 1,
                                        "passed": True,
                                        "conserved_within_tolerance": True,
                                        cons_key: 0.4,
                                        "conservation_tolerance_j": 5.0,
                                    }
                                ],
                            }
                        ],
                    }
                )
                self.assertIsNotNone(lc_ok)
                self.assertTrue(lc_ok["all_passed"])

            # Structured per-rep lifecycle validation rejects violated numeric invariants & failed reps.
            bad_cases = [
                {**lifecycle_ok, "all_passed": False},
                {
                    "reps": 2,
                    "drills": [
                        {
                            "id": "walltime-kill",
                            "repetitions": [
                                {"rep": 1, "passed": True, "stale_active_services": 1},
                                {"rep": 2, "passed": True, "stale_active_services": 0},
                            ],
                        }
                    ],
                },
                {
                    "reps": 1,
                    "drills": [
                        {
                            "id": "load-blackout",
                            "repetitions": [
                                {"rep": 1, "passed": True, "truth_energy_j": 10000.0, "hpc_energy_j": 11000.0},
                            ],
                        }
                    ],
                },
                {
                    "reps": 1,
                    "drills": [
                        {"id": "multinode-watchdog", "repetitions": [{"rep": 1, "passed": True, "gpu_idle_warnings": 1}]}
                    ],
                },
                {
                    "reps": 1,
                    "drills": [
                        {
                            "id": "semantic-phases",
                            "repetitions": [
                                {
                                    "rep": 1,
                                    "passed": True,
                                    "conserved_within_tolerance": True,
                                    "conservation_diff_j": 12.5,
                                    "conservation_tolerance_j": 5.0,
                                }
                            ],
                        }
                    ],
                },
                {
                    "reps": 1,
                    "drills": [
                        {
                            "id": "semantic-phases",
                            "repetitions": [
                                {
                                    "rep": 1,
                                    "passed": True,
                                    "conserved_within_tolerance": True,
                                    "conservation_delta_j": 12.5,
                                    "conservation_tolerance_j": 5.0,
                                }
                            ],
                        }
                    ],
                },
                {
                    "reps": 2,
                    "drills": [{"id": "only-one-rep", "repetitions": [{"rep": 1, "passed": True}]}],
                },
            ]
            for bad in bad_cases:
                with self.assertRaises(ValueError, msg=f"expected ValueError for {bad}"):
                    analyze_campaign.validate_lifecycle_payload(bad)

    def test_paper_macros_has_no_unescaped_underscores_for_all_breakeven_winners(self):
        t1 = {"equiv_margin_pct": 5.0, "rows": []}
        t2 = {"group_a": [], "group_c": []}
        for raw_winner, expected_tex in (
            ("cuda_graph", "CUDA-graph"),
            ("enforce_eager", "Eager"),
            ("custom_mode_v2", r"custom\_mode\_v2"),
        ):
            pe = {
                "cells": [],
                "rankings": {"short_ranking_inverted": True, "long_ranking_inverted": True},
                "breakeven": {
                    "predicted_low_samples": 278,
                    "predicted_high_samples": 347,
                    "measured": {
                        "samples": 500,
                        "n_blocks": 3,
                        "cells": {},
                        "whole_job": {"diff": {"delta": -10.5}, "ci_winner": raw_winner},
                    },
                },
            }
            rendered = analyze_campaign.render_paper_macros(t1, t2, pe)
            self.assertIn(f"\\newcommand{{\\breakevenMeasuredWholeWinner}}{{{expected_tex}}}", rendered)
            for line in rendered.splitlines():
                if line.lstrip().startswith("%"):
                    continue
                self.assertIsNone(re.search(r"(?<!\\)_", line), f"unescaped underscore in {line}")

    def test_undersampled_diff_models_verifies_each_job_independently(self):
        invoked_jobs: list[str] = []

        def fake_run(cmd, **_kwargs):
            jobs_arg = cmd[cmd.index("--jobs") + 1]
            html_out = Path(cmd[cmd.index("--html") + 1])
            invoked_jobs.append(jobs_arg)
            jid = jobs_arg.split(",")[0]
            comparable = jid == "202"  # Simulate 201 blocked, 202 NOT blocked!
            payload = {
                "mode": "comparison",
                "model": {
                    "run_inclusions": [
                        {"job_id": jid, "included_by_default": True},
                        {"job_id": "150", "included_by_default": True},
                    ],
                    "aggregates": [
                        {
                            "metric": "gpu_energy_wh",
                            "comparable": comparable,
                            "not_comparable_reason": None if comparable else "too few telemetry samples (6 samples)",
                        }
                    ],
                },
            }
            html_out.write_text(
                '<script id="hpc-report-data" type="application/json">' + json.dumps(payload) + "</script>",
                encoding="utf-8",
            )
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with tempfile.TemporaryDirectory() as tmp:
            archive_root = Path(tmp) / "archive"
            archive_root.mkdir()
            with mock.patch("subprocess.run", side_effect=fake_run):
                models = analyze_campaign._load_undersampled_diff_models(
                    archive_root=archive_root,
                    report_html=None,
                    undersampled_job_ids=["201", "202"],
                    healthy_ref_job_id="150",
                    hpc_bin="hpc-compose",
                )
            self.assertEqual(invoked_jobs, ["201,150", "202,150"])
            self.assertEqual(set(models.keys()), {"201", "202"})

            trials = [
                {"trial_id": "f1", "scenario": "fidelity", "interval_s": 30, "job_id": "201"},
                {"trial_id": "p1", "scenario": "perturbation", "interval_s": 30, "job_id": "202"},
            ]
            stats_by_job = {
                "201": {
                    "summary": {"wall_seconds": 130.0, "observed_seconds": 129.0, "uncovered_seconds": 1.0, "coverage_ratio": 0.99},
                    "sampling_adequacy": {"tier": "coarse", "sample_count": 6, "too_few_samples": True, "warning": "Only 6 samples"},
                },
                "202": {
                    "summary": {"wall_seconds": 160.0, "observed_seconds": 159.0, "uncovered_seconds": 1.0, "coverage_ratio": 0.99},
                    "sampling_adequacy": {"tier": "coarse", "sample_count": 7, "too_few_samples": True, "warning": "Only 7 samples"},
                },
            }
            t2 = analyze_campaign.analyze_blackout_and_integrity(
                trials,
                stats_by_job=stats_by_job,
                undersampled_diff_models=models,
            )
            row1 = t2["group_a"][0]
            self.assertEqual(row1["n"], 2)
            self.assertEqual(row1["hpc_compose"]["disclosure_accurate"], "2/2")
            # Only 201 was blocked in its independent diff check; 202 must NOT inherit 201's block!
            self.assertEqual(row1["hpc_compose"]["gated_excluded"], "1/2")
            self.assertEqual(row1["diff_checked_count"], 2)
            self.assertTrue(row1["diff_checked"])

    def test_collect_trial_outputs_does_not_duplicate_payload_results_subdir(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            t_dir = root / "truth" / "trial-1"
            t_dir.mkdir(parents=True)
            job_meta = root / "meta" / "101"
            (job_meta / "results").mkdir(parents=True)
            (job_meta / "artifacts" / "payload" / "results").mkdir(parents=True)
            (job_meta / "results" / "latency_summary.json").write_text(
                json.dumps({"latency_p50_ms": 10.0, "latency_p99_ms": 20.0}),
                encoding="utf-8",
            )
            (job_meta / "artifacts" / "payload" / "results" / "latency_summary.json").write_text(
                json.dumps({"latency_p50_ms": 10.0, "latency_p99_ms": 20.0}),
                encoding="utf-8",
            )
            (job_meta / "artifacts" / "payload" / "results" / "extra.json").write_text("{}", encoding="utf-8")

            post = run_campaign.collect_and_score_trial_outputs(
                {"trial_id": "trial-1", "scenario": "perturbation", "inject_blackout_s": None},
                t_dir=t_dir,
                job_metadata_dir=job_meta,
            )
            self.assertEqual(post["copied_results"], ["extra.json", "latency_summary.json"])
            self.assertFalse((t_dir / "results" / "results").exists())
            self.assertTrue((t_dir / "results" / "latency_summary.json").is_file())
            self.assertTrue((t_dir / "results" / "extra.json").is_file())


if __name__ == "__main__":
    unittest.main()
