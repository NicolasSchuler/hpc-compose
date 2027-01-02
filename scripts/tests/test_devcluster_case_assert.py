"""Unit tests for scripts/devcluster_case_assert.py."""

from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import devcluster_case_assert as dca  # noqa: E402  # scripts directory added to sys.path above


def _write_json(path: Path, data: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    return path


def _write_jsonl(path: Path, rows: list[dict[str, object]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")
    return path


class CoreContractsTests(unittest.TestCase):
    def test_preemption_fs_probes_and_remote_contracts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            preempt = _write_json(
                root / "preempt.json",
                {
                    "schema_version": 1,
                    "mode": "preemption",
                    "backend": "slurm",
                    "ok": True,
                    "failure_reason": None,
                    "job_id": "101",
                    "script_path": "/tmp/101.sbatch",
                    "preemption": {
                        "signal": "USR1",
                        "signal_target": "step",
                        "observed_attempt": 1,
                        "observed_is_resume": True,
                    },
                    "phases": [
                        {"name": n, "status": "ok"}
                        for n in ("running", "signal", "requeue", "attempt_2", "terminal", "evaluate")
                    ],
                    "services": [{"completed_successfully": True, "failures": []}],
                },
            )
            self.assertEqual(dca.main(["preemption", str(preempt)]), 0)

            out = io.StringIO()
            with patch("sys.stdout", out):
                self.assertEqual(dca.main(["json-field", str(preempt), "script_path"]), 0)
            self.assertEqual(out.getvalue().strip(), "/tmp/101.sbatch")

            fs_probes = _write_json(
                root / "fs.json",
                {
                    "schema_version": 1,
                    "summary": {"blockers": 0},
                    "passed_checks": [
                        {
                            "message": (
                                "shared filesystem probe passed: compute saw login write, "
                                "login saw compute write, rename atomicity ok, compute headroom"
                            )
                        }
                    ],
                },
            )
            self.assertEqual(dca.main(["fs-probes", str(fs_probes)]), 0)

            rstatus = _write_json(
                root / "rstatus.json",
                {
                    "schema_version": 1,
                    "record": {"job_id": "55"},
                    "scheduler": {"state": "COMPLETED"},
                },
            )
            self.assertEqual(dca.main(["remote-status", str(rstatus), "--job-id", "55"]), 0)
            err = io.StringIO()
            with patch("sys.stderr", err):
                self.assertEqual(dca.main(["remote-status", str(rstatus), "--job-id", "99"]), 1)
            self.assertIn("expected job_id 99", err.getvalue())

            rstats = _write_json(
                root / "rstats.json",
                {
                    "schema_version": 1,
                    "job_id": "55",
                    "scheduler": {"state": "COMPLETED"},
                    "accounting": {"available": True, "rows": [{"job_id": "55"}]},
                },
            )
            self.assertEqual(dca.main(["remote-stats", str(rstats), "--job-id", "55"]), 0)

            rpull = _write_json(
                root / "rpull.json",
                {
                    "schema_version": 1,
                    "job_id": "55",
                    "files": 3,
                    "suggested_command": "rsync -az host:/src /dst",
                },
            )
            self.assertEqual(dca.main(["remote-pull", str(rpull), "--job-id", "55"]), 0)

    def test_local_case_node_failure_and_resumed_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            diag = _write_json(
                root / "diag.json",
                {"summary": {"scheduler_state": "NODE_FAIL", "likely_cause": "a node failed mid-run"}},
            )
            self.assertEqual(dca.main(["node-failure-diagnosis", str(diag)]), 0)

            bad_diag = _write_json(
                root / "bad_diag.json",
                {"summary": {"scheduler_state": "FAILED", "likely_cause": "nonzero exit"}},
            )
            with patch("sys.stderr", io.StringIO()):
                self.assertEqual(dca.main(["node-failure-diagnosis", str(bad_diag)]), 1)

            resumed = _write_json(
                root / "resumed.json",
                {"attempt": 2, "is_resume": True, "scheduler": {"state": "COMPLETED"}},
            )
            self.assertEqual(dca.main(["resumed-completed-status", str(resumed)]), 0)


class OtpContractsTests(unittest.TestCase):
    def test_all_otp_subcommands(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            unauth = _write_json(
                root / "unauth.json",
                {
                    "schema_version": 1,
                    "sessions": [
                        {
                            "login_host": "researcher@localhost",
                            "authenticated": False,
                            "session_state": "auth_required",
                            "freshness": "auth_required",
                        }
                    ],
                },
            )
            self.assertEqual(
                dca.main(["otp-remote-status-unauth", str(unauth), "--login", "researcher@localhost"]),
                0,
            )

            mux = _write_json(
                root / "mux.json",
                {
                    "schema_version": 1,
                    "profile_results": [
                        {
                            "profile": "otp",
                            "status": "unreachable",
                            "reason_kind": "auth_required",
                            "freshness": "auth_required",
                        }
                    ],
                },
            )
            self.assertEqual(dca.main(["otp-mux-poll", str(mux)]), 0)

            bar = _write_json(
                root / "bar.json",
                {
                    "schema_version": 1,
                    "fleet_freshness": "auth_required",
                    "sessions": [{"freshness": "auth_required"}],
                },
            )
            self.assertEqual(dca.main(["otp-bar-unauth", str(bar)]), 0)

            reach = _write_json(
                root / "reach.json",
                {
                    "job_id": "77",
                    "login_host": "researcher@localhost",
                    "remote_port": 8080,
                    "compute_node": "node1",
                    "ssh_command": "ssh -o ControlPath=/tmp/ctl/cm researcher@localhost -L 8080:node1:8080",
                },
            )
            self.assertEqual(
                dca.main(
                    [
                        "otp-reach",
                        str(reach),
                        "--job-id",
                        "77",
                        "--ctl-dir",
                        "/tmp/ctl",
                        "--login",
                        "researcher@localhost",
                    ]
                ),
                0,
            )

            pull = _write_json(
                root / "pull.json",
                {
                    "job_id": "77",
                    "exported": True,
                    "files": 2,
                    "suggested_command": "rsync -az researcher@localhost:/export/ /tmp/pulled/",
                },
            )
            out = io.StringIO()
            with patch("sys.stdout", out):
                self.assertEqual(dca.main(["otp-pull-exported", str(pull), "--job-id", "77"]), 0)
            self.assertIn("rsync -az", out.getvalue())

            auth = _write_json(
                root / "auth.json",
                {"sessions": [{"authenticated": True, "session_state": "authenticated"}]},
            )
            self.assertEqual(dca.main(["otp-remote-status-auth", str(auth)]), 0)

            events = _write_json(
                root / "events.json",
                {
                    "schema_version": 1,
                    "job_id": "77",
                    "present": True,
                    "events": [{"kind": "job.started"}, {"kind": "job.finished"}],
                },
            )
            self.assertEqual(dca.main(["otp-events", str(events), "--job-id", "77"]), 0)

            logout = _write_json(
                root / "logout.json",
                {"schema_version": 1, "sessions": [{"closed": True}]},
            )
            self.assertEqual(dca.main(["otp-logout", str(logout)]), 0)


class E2EContractsTests(unittest.TestCase):
    def test_stdin_extractors_and_multinode_checks(self) -> None:
        out = io.StringIO()
        with (
            patch("sys.stdin", io.StringIO(json.dumps({"log_dir": "/work/.hpc-compose/12/logs"}))),
            patch("sys.stdout", out),
        ):
            self.assertEqual(dca.main(["job-root", "-"]), 0)
        self.assertEqual(out.getvalue().strip(), "/work/.hpc-compose/12")

        out = io.StringIO()
        with (
            patch(
                "sys.stdin",
                io.StringIO(
                    json.dumps({"summary": {"scheduler_state": "PENDING", "likely_cause": "QOS"}})
                ),
            ),
            patch("sys.stdout", out),
        ):
            self.assertEqual(dca.main(["debug-diagnosis", "-"]), 0)
        self.assertEqual(out.getvalue().strip(), "PENDING\tQOS")

        out = io.StringIO()
        with (
            patch("sys.stdin", io.StringIO(json.dumps({"cluster_warnings": ["warn-a", "warn-b"]}))),
            patch("sys.stdout", out),
        ):
            self.assertEqual(dca.main(["validate-cluster-warnings", "-"]), 0)
        self.assertEqual(out.getvalue().splitlines(), ["warn-a", "warn-b"])

        out = io.StringIO()
        with (
            patch(
                "sys.stdin",
                io.StringIO(
                    json.dumps(
                        {
                            "services": [
                                {"service_name": "server", "nodelist": "node1"},
                                {"service_name": "client", "nodelist": "node2"},
                            ]
                        }
                    )
                ),
            ),
            patch("sys.stdout", out),
        ):
            self.assertEqual(dca.main(["e2e-multinode-placement", "-"]), 0)
        self.assertEqual(out.getvalue().strip(), "node1 node2")

        cov_text = (
            json.dumps({"collector": "cpu", "expected_nodes": 2, "observed_nodes": 2}) + "\n"
        )
        with patch("sys.stdin", io.StringIO(cov_text)):
            self.assertEqual(dca.main(["e2e-multinode-coverage", "-"]), 0)

    def test_multi_service_dir_simulated_gpu_degraded_and_bundle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            job_dir = root / "job1"
            _write_json(job_dir / "host.json", {"kernel": "6.8.0", "slurm_version": "25.11"})
            _write_json(
                job_dir / "state.json",
                {
                    "job_status": "COMPLETED",
                    "services": [
                        {
                            "service_name": "server",
                            "started_at": 10,
                            "ready_at": 12,
                            "stop_reason": "completed_trigger",
                            "first_failure_exit_code": None,
                        }
                    ],
                },
            )
            _write_json(job_dir / "metrics" / "meta.json", {"collectors": [{"name": "cpu"}]})
            _write_jsonl(job_dir / "metrics" / "cpu.jsonl", [{"u": 1}, {"u": 2}])
            _write_jsonl(job_dir / "metrics" / "coverage.jsonl", [{"collector": "cpu"}])

            out = io.StringIO()
            with patch("sys.stdout", out):
                self.assertEqual(dca.main(["e2e-multi-service-dir", str(job_dir)]), 0)
            self.assertEqual(out.getvalue().strip(), "3a-ok")

            summary = _write_json(
                root / "summary.json",
                {
                    "host_facts": {"kernel": "6.8", "slurm_version": "25.11"},
                    "summary": {"observed_seconds": 12.5, "cpu_util_pct": {"mean": 4.2}},
                },
            )
            self.assertEqual(dca.main(["e2e-multi-service-summary", str(summary)]), 0)

            gpu_stats = _write_json(
                root / "gpu_stats.json",
                {
                    "host_facts": {
                        "gpus": [
                            {"name": "hpc-compose simulated GPU"},
                            {"name": "hpc-compose simulated GPU"},
                        ]
                    },
                    "sampler": {"gpu": {"nodes": [{"node": "node2", "gpu_count": 2}]}},
                    "summary": {
                        "peak_gpu_memory_mib": 6144,
                        "gpu_util_pct": {"max": 42.5},
                        "idle_gpu_seconds": 10.0,
                    },
                },
            )
            gpu_rows = _write_jsonl(
                root / "gpu.jsonl",
                [
                    {"node": "node2", "index": "0", "utilization_gpu": "85", "memory_used_mib": "6144"},
                    {"node": "node2", "index": "1", "utilization_gpu": "0", "memory_used_mib": "0"},
                ],
            )
            gpu_procs = _write_jsonl(
                root / "gpu_procs.jsonl",
                [{"gpu_uuid": "GPU-SIMULATED-node2-0", "used_memory_mib": "6144"}],
            )
            out = io.StringIO()
            with patch("sys.stdout", out):
                self.assertEqual(
                    dca.main(
                        [
                            "e2e-simulated-gpu",
                            "--stats",
                            str(gpu_stats),
                            "--gpu-jsonl",
                            str(gpu_rows),
                            "--gpu-processes",
                            str(gpu_procs),
                        ]
                    ),
                    0,
                )
            self.assertIn("peak memory 6144 MiB", out.getvalue())

            dg_cov = _write_jsonl(
                root / "dg_cov.jsonl",
                [
                    {
                        "collector": "cpu",
                        "expected_nodes": 2,
                        "observed_nodes": 1,
                        "degraded": True,
                        "reason": "sampler_timeout",
                        "scope": "allocation",
                    },
                    {"collector": "cpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": False, "scope": "allocation"},
                    {"collector": "cpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": False, "scope": "allocation"},
                    {"collector": "cpu", "expected_nodes": 2, "observed_nodes": 2, "degraded": False, "scope": "allocation"},
                ],
            )
            dg_meta = _write_json(
                root / "dg_meta.json",
                {"collectors": [{"name": "cpu", "coverage": {"degraded": True, "degraded_ticks": 1}}]},
            )
            out = io.StringIO()
            with patch("sys.stdout", out):
                self.assertEqual(
                    dca.main(["e2e-degraded-telemetry", "--coverage", str(dg_cov), "--meta", str(dg_meta)]),
                    0,
                )
            self.assertEqual(out.getvalue().strip(), "TELEMETRY GAPS")

            exp = _write_json(
                root / "exp.json",
                {"export": {"file_count": 7, "receipt": {"primary_job_id": "88", "replay_verified": True}}},
            )
            ver = _write_json(
                root / "ver.json",
                {
                    "verify": {
                        "verified": True,
                        "jobs_replayed": ["88"],
                        "files_verified": 7,
                        "redaction": {"hostnames_pseudonymized": 2},
                    }
                },
            )
            self.assertEqual(
                dca.main(["e2e-bundle-verify", "--export", str(exp), "--verify", str(ver), "--job-id", "88"]),
                0,
            )

            live = _write_json(
                root / "live.json",
                {"summary": {"observed_seconds": 14.0, "uncovered_seconds": 6.0, "coverage_ratio": 0.7}},
            )
            replay = _write_json(
                root / "replay.json",
                {"summary": {"observed_seconds": 14.0, "uncovered_seconds": 6.0, "coverage_ratio": 0.7}},
            )
            out = io.StringIO()
            with patch("sys.stdout", out):
                self.assertEqual(
                    dca.main(["e2e-bundle-replay", "--live", str(live), "--replay", str(replay)]),
                    0,
                )
            self.assertIn("coverage 0.7", out.getvalue())


class EvalDrillContractsTests(unittest.TestCase):
    def test_all_eval_drill_subcommands_and_aggregation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            host_dir = root / "drills"

            # 1. load-blackout
            cmp_jsonl = _write_json(
                root / "compare.json",
                {
                    "hpc_compose": {
                        "gpu_coverage": {"degraded": True},
                        "gpu_energy_basis": "outage_excluded",
                        "energy_j": 1200.0,
                        "uncovered_s": 7.0,
                        "coverage_ratio": 0.65,
                    },
                    "manual_naive": {"energy_j": 2500.0, "uncovered_s": 0.0, "degraded": False},
                    "manual_gap_aware": {"energy_j": 1150.0, "gap_count": 1, "degraded": True},
                },
            )
            cmp_manual = _write_json(
                root / "compare_manual.json",
                {
                    "manual_naive": {"energy_j": 2600.0, "uncovered_s": 0.0, "degraded": False},
                    "manual_gap_aware": {
                        "energy_j": 1100.0,
                        "gap_count": 1,
                        "uncovered_s": 7.0,
                        "degraded": True,
                    },
                    "truth": {"energy_j": 1800.0},
                },
            )
            self.assertEqual(
                dca.main(
                    [
                        "drill-load-blackout",
                        "--compare",
                        str(cmp_jsonl),
                        "--compare-manual",
                        str(cmp_manual),
                        "--rep",
                        "1",
                        "--job-id",
                        "10",
                        "--out",
                        str(host_dir / "load-blackout" / "rep-1" / "rep_result.json"),
                    ]
                ),
                0,
            )

            # 2. multinode-watchdog
            wd_stats = _write_json(
                root / "wd_stats.json",
                {
                    "sampler": {
                        "collectors": [
                            {
                                "name": "gpu",
                                "coverage": {
                                    "expected_nodes": 2,
                                    "observed_nodes": 1,
                                    "degraded": True,
                                },
                            }
                        ]
                    },
                    "watchdog": {"enabled": True, "status": "ok", "observations": []},
                },
            )
            self.assertEqual(
                dca.main(
                    [
                        "drill-multinode-watchdog",
                        "--stats",
                        str(wd_stats),
                        "--rep",
                        "1",
                        "--job-id",
                        "11",
                        "--out",
                        str(host_dir / "multinode-watchdog" / "rep-1" / "rep_result.json"),
                    ]
                ),
                0,
            )

            # 3. walltime-kill
            wt_status = _write_json(
                root / "wt_status.json",
                {
                    "scheduler": {"state": "TIMEOUT", "failed": True},
                    "services": [{"name": "sleeper", "status": "exited"}],
                    "verification": {
                        "checks": [{"id": "scheduler-vs-runtime", "status": "ok", "severity": "info"}]
                    },
                },
            )
            self.assertEqual(
                dca.main(
                    [
                        "drill-walltime-kill",
                        "--status",
                        str(wt_status),
                        "--rep",
                        "1",
                        "--job-id",
                        "12",
                        "--out",
                        str(host_dir / "walltime-kill" / "rep-1" / "rep_result.json"),
                    ]
                ),
                0,
            )

            # 4. lifecycle-recovery
            ps_json = _write_json(
                root / "ps.json",
                {
                    "services": [
                        {"service_name": "driver", "restart_count": 1},
                        {
                            "service_name": "server",
                            "restart_count": 0,
                            "stop_reason": "completed_trigger",
                        },
                    ]
                },
            )
            self.assertEqual(
                dca.main(
                    [
                        "drill-lifecycle-recovery",
                        "--ps",
                        str(ps_json),
                        "--rep",
                        "1",
                        "--job-id",
                        "13",
                        "--graceful-job-id",
                        "14",
                        "--manifest-ok",
                        "1",
                        "--partial-ok",
                        "1",
                        "--status-ok",
                        "1",
                        "--salvaged-bytes",
                        "15",
                        "--out",
                        str(host_dir / "lifecycle-recovery" / "rep-1" / "rep_result.json"),
                    ]
                ),
                0,
            )

            # 5. semantic-phases
            ev_json = _write_json(
                root / "events.json",
                {
                    "events": [
                        {"kind": "phase.entered", "phase": "warmup"},
                        {"kind": "phase.entered", "phase": "eval"},
                    ]
                },
            )
            st_phases = _write_json(
                root / "stats_phases.json",
                {
                    "phases": {
                        "source": "declared",
                        "conservation": {
                            "conserved_within_tolerance": True,
                            "gpu_energy_wh_total": 1.0,
                            "main_track_gpu_energy_wh": 0.9999,
                        },
                    }
                },
            )
            self.assertEqual(
                dca.main(
                    [
                        "drill-semantic-phases",
                        "--events",
                        str(ev_json),
                        "--stats",
                        str(st_phases),
                        "--rep",
                        "1",
                        "--job-id",
                        "15",
                        "--out",
                        str(host_dir / "semantic-phases" / "rep-1" / "rep_result.json"),
                    ]
                ),
                0,
            )

            # 6. aggregate all 5 drills
            agg_out = root / "drills_report.json"
            self.assertEqual(
                dca.main(
                    [
                        "drill-aggregate",
                        "--host-dir",
                        str(host_dir),
                        "--out",
                        str(agg_out),
                        "--tool-version",
                        "hpc-compose 0.5.4",
                        "--timestamp-utc",
                        "2027-01-02T00:00:00Z",
                        "--reps",
                        "1",
                        "--drills",
                        "load-blackout",
                        "multinode-watchdog",
                        "walltime-kill",
                        "lifecycle-recovery",
                        "semantic-phases",
                    ]
                ),
                0,
            )
            report = json.loads(agg_out.read_text(encoding="utf-8"))
            self.assertTrue(report["all_passed"])
            self.assertEqual(len(report["drills"]), 5)

            # 7. drill-write-failure & drill-analytic-truth
            fail_out = root / "fail.json"
            self.assertEqual(
                dca.main(
                    [
                        "drill-write-failure",
                        "--out",
                        str(fail_out),
                        "--rep",
                        "1",
                        "--job-id",
                        "",
                        "--reason",
                        "boom",
                    ]
                ),
                0,
            )
            fail_doc = json.loads(fail_out.read_text(encoding="utf-8"))
            self.assertFalse(fail_doc["passed"])
            self.assertIsNone(fail_doc["job_id"])

            manual_csv = root / "manual.csv"
            manual_csv.write_text(
                "2026/12/17 09:00:00.000, 0, GPU-SIM-0, 90, 250.0\n"
                "2026/12/17 09:00:10.000, 0, GPU-SIM-0, 0, 25.0\n",
                encoding="utf-8",
            )
            schedule_txt = root / "schedule.txt"
            schedule_txt.write_text("1797498000.0 1797498006.0 1797498010.0\n", encoding="utf-8")
            truth_out = root / "truth.json"
            self.assertEqual(
                dca.main(
                    [
                        "drill-analytic-truth",
                        "--manual-csv",
                        str(manual_csv),
                        "--schedule",
                        str(schedule_txt),
                        "--out",
                        str(truth_out),
                    ]
                ),
                0,
            )
            truth = json.loads(truth_out.read_text(encoding="utf-8"))
            self.assertEqual(truth["gpu_count"], 1)
            self.assertGreater(truth["energy_j"], 0.0)


if __name__ == "__main__":
    unittest.main()
