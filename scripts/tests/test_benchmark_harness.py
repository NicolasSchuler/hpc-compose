"""End-to-end tests for the benchmark pilot pre-check, runner, verifier, analyzer, and chart."""

from __future__ import annotations

from collections import defaultdict
import datetime as dt
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
BENCHMARK_DIR = REPO_ROOT / "scripts" / "benchmark"
SPECS_DIR = BENCHMARK_DIR / "specs"
if str(BENCHMARK_DIR) not in sys.path:
    sys.path.insert(0, str(BENCHMARK_DIR))

import analyze_campaign  # noqa: E402
import load_generators  # noqa: E402
import plot_phase_breakdown  # noqa: E402
import run_campaign  # noqa: E402
import verify_integrity  # noqa: E402


class _MockOpenAiHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:  # noqa: N802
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

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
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
                rows = [json.loads(l) for l in app_metrics.read_text(encoding="utf-8").splitlines() if l.strip()]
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
            for t in m1["trials"]:
                if t["scenario"] == "perturbation":
                    pert_blocks[t["block"]].append(t["arm"])
            self.assertEqual(len(pert_blocks), 5)
            for blk, arms in pert_blocks.items():
                self.assertEqual(sorted(arms), ["1s", "30s", "5s", "manual_loop", "off"], f"block {blk} unbalanced")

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
                        {"sampled_at": dt.datetime.fromtimestamp(base_epoch + s, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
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
            for s in list(range(0, 31)) + list(range(60, 91)):
                ts_str = dt.datetime.fromtimestamp(base_epoch + s, tz=dt.timezone.utc).strftime("%Y/%m/%d %H:%M:%S.000")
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
            # Table 2 Group A: real report.html gate observed, naive fails bound/discl/gate, gap-aware passes B/D only, hpc passes all 3
            row_a = t2["group_a"][0]
            self.assertEqual(row_a["gate_observed_count"], 1)
            self.assertEqual(row_a["naive"]["bound_sound"], "0/1")
            self.assertEqual(row_a["gap_aware"]["bound_sound"], "1/1")
            self.assertEqual(row_a["gap_aware"]["disclosure_accurate"], "1/1")
            self.assertEqual(row_a["gap_aware"]["gated_excluded"], "0/1")
            self.assertEqual(row_a["hpc_compose"]["all_passed"], "1/1")
            self.assertTrue((out_dir / "table2.tex").is_file())
            self.assertEqual(len(t2["group_b"]), 1)

            # CI-verified within-tier ranking inversion on Short (Eager wins whole-job; CG wins eval-only), not on Long
            self.assertTrue(pe["rankings"]["short_ranking_inverted"])
            self.assertFalse(pe["rankings"]["long_ranking_inverted"])
            self.assertIn(r"\newcommand{\shortTierRankingInverted}{true}", macros)

            # Deterministic SVG
            svg_a = plot_phase_breakdown.render_phase_breakdown_svg(pe)
            svg_b = plot_phase_breakdown.render_phase_breakdown_svg(pe)
            self.assertEqual(svg_a, svg_b)
            self.assertIn("unattr-hatch", svg_a)
            self.assertIn("#007A59", svg_a)


if __name__ == "__main__":
    unittest.main()
