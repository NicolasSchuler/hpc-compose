from __future__ import annotations

import contextlib
import copy
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

SCRIPT = Path(__file__).parents[1] / "static_analysis_pilot.py"
SPEC = importlib.util.spec_from_file_location("static_analysis_pilot", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
pilot = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pilot)


def lint_payload(**overrides):
    return {
        "schema_version": 2,
        "passed": True,
        "error_count": 0,
        "findings": [],
        "limitations": [],
        "limitation_details": [],
        **overrides,
    }


def limitation(rule="HPC010"):
    return {
        "code": "missing_cpu_request",
        "rule": rule,
        "service": "worker",
        "field": "services.worker.x-slurm.cpus_per_task",
        "message": "The CPU request is missing.",
        "recommendation": "Declare the intended CPU request.",
        "scope": "allocation_total",
    }


def human_reference():
    # Fabricated test metadata only. Never written into pilot research results.
    return {
        "kind": "independent_human_adjudication",
        "reviewers": ["Test reviewer"],
        "adjudicator": "Test adjudicator",
        "date": "2026-10-04",
        "independent_of_tool_output": True,
        "independent_of_calibration_expectations": True,
        "procedure": "Synthetic unit-test input; no actual human judgement.",
    }


class StaticAnalysisPilotTests(unittest.TestCase):
    def setUp(self):
        self.cases = pilot.load_cases(pilot.FIXTURES / "cases.json")
        self.positive = next(
            case for case in self.cases if case["id"] == "constructed-positive"
        )

    def run_main(self, arguments=(), side_effect=None, return_value=None):
        stdout = io.StringIO()
        with (
            mock.patch.object(
                pilot, "run_case", side_effect=side_effect, return_value=return_value
            ),
            contextlib.redirect_stdout(stdout),
        ):
            code = pilot.main(["--binary", sys.executable, *arguments])
        return code, json.loads(stdout.getvalue())

    def test_partial_findings_remain_detected_without_hiding_unknown_context(self):
        payload = lint_payload(
            findings=[{"code": "HPC010"}, {"code": "HPC010"}],
            limitation_details=[limitation("HPC010"), limitation("HPC011")],
        )
        decisions = pilot.classify(self.positive, payload, None, {})
        self.assertEqual(decisions["HPC010"]["status"], "detected")
        self.assertEqual(decisions["HPC010"]["finding_instances"], 2)
        self.assertEqual(
            decisions["HPC010"]["limitation_reasons"], ["missing_cpu_request"]
        )
        self.assertEqual(decisions["HPC011"]["status"], "unknown")
        self.assertEqual(decisions["HPC013"]["status"], "not_detected")
        summary = pilot.summarize([{"group": "calibration", "rules": decisions}], None)
        self.assertEqual(summary["calibration"]["HPC010"]["detected"], 1)
        self.assertEqual(
            summary["calibration"]["HPC010"]["detected_with_limitations"], 1
        )
        self.assertIsNone(summary["calibration"]["HPC010"]["independent_accuracy"])

    def test_legacy_limitations_cannot_turn_undecided_cases_into_clean_negatives(self):
        payload = lint_payload(limitations=["Some comparisons are unavailable."])
        payload["limitation_details"] = None
        decisions = pilot.classify(self.positive, payload, None, {})
        self.assertTrue(all(row["status"] == "unknown" for row in decisions.values()))
        self.assertEqual(
            decisions["HPC010"]["limitation_reasons"],
            ["legacy_limitations_unattributed"],
        )

    def test_abstained_positives_remain_in_recall_and_inapplicable_cases_are_excluded(
        self,
    ):
        rows = []
        labels = [
            "positive",
            "positive",
            "positive",
            "negative",
            "negative",
            "negative",
            "unresolved",
            None,
            "inapplicable",
        ]
        outcomes = [
            "detected",
            "not_detected",
            "unknown",
            "detected",
            "not_detected",
            "unknown",
            "detected",
            "detected",
            "detected",
        ]
        for index, (label, status) in enumerate(zip(labels, outcomes)):
            case = copy.deepcopy(self.positive)
            case["id"] = str(index)
            payload = lint_payload()
            if status == "detected":
                payload["findings"] = [{"code": "HPC010"}]
            elif status == "unknown":
                payload["limitation_details"] = [limitation()]
            supplied = (
                {} if label is None else {(str(index), "HPC010"): {"label": label}}
            )
            rows.append(
                {
                    "group": "calibration",
                    "rules": pilot.classify(case, payload, None, supplied),
                }
            )
        summary = pilot.summarize(rows, human_reference())["calibration"]["HPC010"]
        self.assertEqual(summary["eligible"], 8)
        self.assertEqual(summary["inapplicable"], 1)
        self.assertEqual(summary["decision_coverage"], pilot.fraction(6, 8))
        metrics = summary["independent_accuracy"]
        self.assertEqual(metrics["precision"], pilot.fraction(1, 2))
        self.assertEqual(metrics["recall_all_positives"], pilot.fraction(1, 3))
        self.assertEqual(metrics["positive_unknown"], 1)
        self.assertEqual(metrics["false_negative_decided"], 1)
        self.assertEqual(metrics["negative_unknown"], 1)
        self.assertEqual(metrics["detections_without_resolved_label"], 2)
        self.assertEqual(metrics["resolved_label_coverage"], pilot.fraction(6, 8))
        self.assertIsNone(pilot.fraction(0, 0)["value"])

    def test_labels_require_independence_evidence_and_known_unique_case_rule_pairs(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "labels.json"
            valid = {
                "reference": human_reference(),
                "labels": [
                    {
                        "case": "constructed-positive",
                        "rule": "HPC010",
                        "label": "positive",
                        "evidence": "Synthetic test label only.",
                    }
                ],
            }
            path.write_text(json.dumps(valid), encoding="utf-8")
            reference, labels = pilot.load_labels(path, self.cases)
            self.assertIsNotNone(reference)
            self.assertEqual(len(labels), 1)
            bad_payloads = []
            bad_payloads.append({"reference": human_reference(), "labels": []})
            for key in (
                "independent_of_tool_output",
                "independent_of_calibration_expectations",
            ):
                bad = copy.deepcopy(valid)
                bad["reference"][key] = False
                bad_payloads.append(bad)
            bad = copy.deepcopy(valid)
            bad["labels"].append(bad["labels"][0])
            bad_payloads.append(bad)
            for field, value in (
                ("case", "absent"),
                ("rule", []),
                ("evidence", ""),
                ("label", []),
            ):
                bad = copy.deepcopy(valid)
                bad["labels"][0][field] = value
                bad_payloads.append(bad)
            for bad in bad_payloads:
                with self.subTest(payload=bad):
                    path.write_text(json.dumps(bad), encoding="utf-8")
                    with self.assertRaises(pilot.PilotError):
                        pilot.load_labels(path, self.cases)
            self.assertEqual(
                pilot.load_labels(pilot.FIXTURES / "labels-template.json", self.cases),
                (None, {}),
            )

    def test_lint_invocation_uses_copied_inputs_offline_and_no_ambient_overrides(self):
        source = (pilot.ROOT / self.positive["path"]).read_bytes()

        def invoke(command, **options):
            self.assertIn("--offline", command)
            self.assertEqual(
                command[command.index("--settings-file") + 1], pilot.os.devnull
            )
            self.assertIn("--allow-warnings", command)
            self.assertNotIn("--fix", command)
            self.assertEqual(options["env"]["LANG"], "C")
            self.assertEqual(options["env"]["LC_ALL"], "C")
            self.assertTrue(Path(options["env"]["HOME"]).is_dir())
            self.assertEqual(options["env"]["XDG_CONFIG_HOME"], options["env"]["HOME"])
            self.assertNotIn("SBATCH_GPUS", options["env"])
            self.assertNotIn("OMP_NUM_THREADS", options["env"])
            self.assertEqual(
                options["env"].get("LLVM_PROFILE_FILE"),
                "/tmp/coverage/hpc-compose-%p-%m.profraw",
            )
            copied = Path(command[command.index("--file") + 1])
            self.assertEqual(copied.read_bytes(), source)
            self.assertEqual(copied.parent, Path(options["cwd"]))
            self.assertFalse(copied.is_relative_to(pilot.ROOT))
            return subprocess.CompletedProcess(
                command, 0, json.dumps(lint_payload()), "diagnostic\n"
            )

        with (
            mock.patch.dict(
                os.environ,
                {
                    "SBATCH_GPUS": "999",
                    "OMP_NUM_THREADS": "999",
                    "LLVM_PROFILE_FILE": "/tmp/coverage/hpc-compose-%p-%m.profraw",
                },
            ),
            mock.patch.object(pilot.subprocess, "run", side_effect=invoke),
        ):
            result = pilot.run_case(Path(sys.executable), self.positive, 2)
        self.assertEqual(result["stderr"], "diagnostic")
        self.assertEqual((pilot.ROOT / self.positive["path"]).read_bytes(), source)

    def test_child_failures_invalid_json_and_error_payloads_are_not_negative_results(
        self,
    ):
        invalid = [
            subprocess.CompletedProcess([], 4, json.dumps(lint_payload()), "rejected"),
            subprocess.CompletedProcess([], 0, "log line\n{}", ""),
            subprocess.CompletedProcess(
                [], 0, json.dumps(lint_payload(error_count=1)), ""
            ),
            subprocess.CompletedProcess([], 0, json.dumps({"findings": []}), ""),
            subprocess.CompletedProcess(
                [], 0, json.dumps(lint_payload(limitation_details=[{}])), ""
            ),
            subprocess.CompletedProcess(
                [], 0, json.dumps(lint_payload(applied_fixes=[{}])), ""
            ),
        ]
        for result in invalid:
            with (
                self.subTest(result=result),
                mock.patch.object(pilot.subprocess, "run", return_value=result),
                self.assertRaises(pilot.PilotError),
            ):
                pilot.run_case(Path(sys.executable), self.positive, 2)
        for error in (OSError("cannot execute"), subprocess.TimeoutExpired("lint", 2)):
            with (
                mock.patch.object(pilot.subprocess, "run", side_effect=error),
                self.assertRaises(pilot.PilotError),
            ):
                pilot.run_case(Path(sys.executable), self.positive, 2)

    def test_failed_cases_stay_in_eligible_denominator_and_emit_one_json_report(self):
        code, report = self.run_main(side_effect=pilot.PilotError("timed out"))
        self.assertEqual(code, 2)
        self.assertEqual(report["status"], "error")
        cpu = report["summary"]["repository"]["HPC010"]
        self.assertEqual(cpu["eligible"], 5)
        self.assertEqual(cpu["unknown"], 0)
        self.assertEqual(cpu["execution_failed"], 5)
        self.assertEqual(cpu["decision_coverage"], pilot.fraction(0, 5))
        self.assertEqual(cpu["unknown_reasons"], {})
        self.assertTrue(
            all(
                "analysis_failed" in row["rules"]["HPC010"]["limitation_reasons"]
                for row in report["cases"]
                if row["group"] == "repository"
            )
        )
        self.assertEqual(report["human_validation"], "pending")

    def test_calibration_mismatch_has_its_own_nonzero_exit(self):
        code, report = self.run_main(return_value=lint_payload())
        self.assertEqual(code, 1)
        self.assertEqual(report["status"], "calibration_mismatch")
        self.assertTrue(report["calibration_mismatches"])
        self.assertTrue(all(row["error"] is None for row in report["cases"]))

    def test_argument_and_input_errors_emit_json_without_tracebacks(self):
        for arguments in (
            ("--timeout", "nan"),
            ("--timeout", "0"),
            ("--no-such-option",),
            ("--cases", "/absent/cases.json"),
        ):
            with self.subTest(arguments=arguments):
                code, report = self.run_main(arguments)
                self.assertEqual(code, 2)
                self.assertEqual(report["status"], "error")
                self.assertTrue(report["error"])
        result = subprocess.run(
            [sys.executable, str(SCRIPT), "--binary", "/absent/hpc-compose"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout)["status"], "error")
        self.assertEqual(result.stderr, "")

    def test_declared_context_is_copied_without_undeclared_neighbors(self):
        case = next(
            case for case in self.cases if case["id"] == "context-env-file-benign"
        )
        sources = pilot.case_inputs(case)

        def invoke(command, **options):
            work = Path(options["cwd"])
            for relative, source in sources.items():
                self.assertEqual((work / relative).read_bytes(), source.read_bytes())
            self.assertEqual(
                {
                    str(path.relative_to(work))
                    for path in work.rglob("*")
                    if path.is_file()
                },
                set(case["context"]["files"]),
            )
            self.assertIn(
                'OMP_NUM_THREADS = "16"',
                (work / ".hpc-compose/cluster.toml").read_text(),
            )
            return subprocess.CompletedProcess(
                command, 0, json.dumps(lint_payload()), ""
            )

        with mock.patch.object(pilot.subprocess, "run", side_effect=invoke):
            self.assertEqual(
                pilot.run_case(Path(sys.executable), case, 2)["outcome"], "analyzed"
            )

    def test_context_rejects_external_paths_symlinks_missing_and_undeclared_inputs(
        self,
    ):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "bundle").mkdir()
            (root / "bundle/compose.yaml").write_text("services: {}\n")
            (root / "outside.yaml").write_text("services: {}\n")
            (root / "bundle/link.yaml").symlink_to(root / "outside.yaml")
            (root / "linked-dir").symlink_to(root / "bundle", target_is_directory=True)
            case = copy.deepcopy(self.positive)
            case["path"] = "bundle/compose.yaml"
            case["context"] = {"root": "bundle", "files": ["compose.yaml"]}
            with mock.patch.object(pilot, "ROOT", root):
                self.assertEqual(set(pilot.case_inputs(case)), {"compose.yaml"})
                for relative in (
                    "../outside.yaml",
                    "/etc/passwd",
                    "link.yaml",
                    "missing.yaml",
                    ".env",
                    ".hpc-compose/settings.toml",
                ):
                    bad = copy.deepcopy(case)
                    bad["context"]["files"].append(relative)
                    with (
                        self.subTest(relative=relative),
                        self.assertRaises(pilot.PilotError),
                    ):
                        pilot.case_inputs(bad)
                for changed in (
                    {"root": "linked-dir", "files": ["compose.yaml"]},
                    {"root": "bundle", "files": ["compose.yaml", "compose.yaml"]},
                    {"root": "bundle", "files": []},
                    {"root": "bundle", "files": ["link.yaml"]},
                ):
                    bad = copy.deepcopy(case)
                    bad["context"] = changed
                    with (
                        self.subTest(context=changed),
                        self.assertRaises(pilot.PilotError),
                    ):
                        pilot.case_inputs(bad)

    def test_cases_validate_environment_track_and_calibration_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "cases.json"
            variants = []
            submission = next(
                case
                for case in self.cases
                if case["id"] == "submission-changed-resource"
            )
            for environment in (
                {"PATH": "/host/bin"},
                {"SBATCH_GPUS": 9},
                {"SBATCH_GPUS": "bad\x00value"},
            ):
                bad = copy.deepcopy(submission)
                bad["environment"] = environment
                variants.append(bad)
            bad = copy.deepcopy(self.positive)
            bad["environment"] = {"SBATCH_GPUS": "9"}
            variants.append(bad)
            bad = copy.deepcopy(
                next(case for case in self.cases if case["id"] == "raw-owned-long")
            )
            bad.pop("expected_rejection")
            variants.append(bad)
            bad = copy.deepcopy(self.positive)
            bad.pop("path")
            variants.append(bad)
            for bad in variants:
                path.write_text(json.dumps({"cases": [bad]}))
                with self.subTest(case=bad), self.assertRaises(pilot.PilotError):
                    pilot.load_cases(path)

    def test_expected_rejection_is_neither_execution_failure_nor_advisory_negative(
        self,
    ):
        case = next(case for case in self.cases if case["id"] == "raw-owned-long")
        expected = case["expected_rejection"]
        stderr = "\n".join([expected["code"], expected["field"], expected["message"]])
        with mock.patch.object(
            pilot.subprocess,
            "run",
            return_value=subprocess.CompletedProcess([], 2, "", stderr),
        ):
            rejected = pilot.run_case(Path(sys.executable), case, 2)
        raw = pilot.classify(case, rejected, None, {})["raw_options"]
        self.assertEqual(raw["status"], "rejected")
        self.assertTrue(raw["calibration_matches"])
        static = pilot.classify(self.positive, rejected, None, {})
        self.assertTrue(
            all(row["status"] == "invalid_configuration" for row in static.values())
        )
        rejected["diagnostic_code"] = "hpc_compose::spec::missing_services"
        self.assertFalse(
            pilot.classify(case, rejected, None, {})["raw_options"][
                "calibration_matches"
            ]
        )
        with mock.patch.object(pilot, "load_cases", return_value=[case]):
            code, report = self.run_main(return_value=rejected)
        self.assertEqual(code, 1)
        self.assertEqual(
            report["summary"]["raw_option_calibration"]["raw_options"]["rejected"], 1
        )
        self.assertEqual(report["tracks"]["raw_options"]["execution_failures"], 0)
        with mock.patch.object(
            pilot.subprocess,
            "run",
            return_value=subprocess.CompletedProcess(
                [], 2, "", "hpc_compose::error\n\n  x invalid configuration"
            ),
        ):
            generic = pilot.run_case(Path(sys.executable), case, 2)
        self.assertEqual(generic["outcome"], "rejected")
        self.assertFalse(
            pilot.classify(case, generic, None, {})["raw_options"][
                "calibration_matches"
            ]
        )

    def submission_result(self, command, **options):
        self.assertIn("up", command)
        self.assertIn("--dry-run", command)
        self.assertNotIn("--local", command)
        self.assertNotIn("--fix", command)
        preview = Path(command[command.index("--script-out") + 1])
        preview.write_text("#!/bin/sh\n# render only\n")
        payload = {
            "schema_version": 1,
            "dry_run": True,
            "submitted": False,
            "launched": False,
            "tracking_persisted": False,
            "job_id": None,
        }
        notice = {
            "schema_version": 1,
            "level": "warning",
            "code": "HPC014",
            "message": "Controlled override.",
        }
        return subprocess.CompletedProcess(
            command, 0, json.dumps(payload), json.dumps(notice)
        )

    def test_submission_environment_is_explicit_and_report_hides_unrelated_values(self):
        case = next(
            case for case in self.cases if case["id"] == "submission-unrelated-inputs"
        )

        def invoke(command, **options):
            self.assertEqual(
                {
                    key: value
                    for key, value in options["env"].items()
                    if key.startswith("SBATCH_")
                },
                case["environment"],
            )
            self.assertNotIn("OMP_NUM_THREADS", options["env"])
            result = self.submission_result(command, **options)
            result.stderr = ""
            return result

        with (
            mock.patch.dict(
                os.environ, {"SBATCH_GPUS": "999", "OMP_NUM_THREADS": "999"}
            ),
            mock.patch.object(pilot.subprocess, "run", side_effect=invoke),
        ):
            result = pilot.run_case(Path(sys.executable), case, 2)
        self.assertEqual(result["findings"], [])
        with mock.patch.object(pilot, "load_cases", return_value=[case]):
            code, report = self.run_main(return_value=result)
        self.assertEqual(code, 0)
        text = json.dumps(report)
        for value in case["environment"].values():
            self.assertNotIn(value, text)
        self.assertEqual(report["tracks"]["submission_environment"]["cases"], 1)

    def test_submission_side_effects_and_forbidden_tools_are_execution_errors(self):
        case = next(
            case for case in self.cases if case["id"] == "submission-changed-resource"
        )
        for kind in ("source", "state", "tool", "invalid-preview", "bad-notice"):

            def invoke(command, kind=kind, **options):
                result = self.submission_result(command, **options)
                work = Path(options["cwd"])
                if kind == "source":
                    (work / "compose.yaml").write_text("changed")
                elif kind == "state":
                    (work / ".hpc-compose/tracking.json").write_text("{}")
                elif kind == "tool":
                    tool = command[command.index("--sbatch-bin") + 1]
                    process = subprocess.Popen(
                        [tool],
                        env=options["env"],
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                    )
                    process.communicate(timeout=2)
                    self.assertEqual(process.returncode, 97)
                elif kind == "invalid-preview":
                    payload = json.loads(result.stdout)
                    payload["submitted"] = True
                    result.stdout = json.dumps(payload)
                else:
                    result.stderr = "non-JSON notice"
                return result

            with (
                self.subTest(kind=kind),
                mock.patch.object(pilot.subprocess, "run", side_effect=invoke),
                self.assertRaises(pilot.PilotError),
            ):
                pilot.run_case(Path(sys.executable), case, 2)

    def test_static_and_raw_tracks_reject_input_config_and_tool_side_effects(self):
        cases = [
            self.positive,
            next(case for case in self.cases if case["id"] == "raw-owned-long"),
        ]
        for case in cases:
            for relative in (
                "compose.yaml",
                ".hpc-compose/cluster.toml",
                ".hpc-compose/tracking.json",
            ):

                def invoke(command, relative=relative, **options):
                    (Path(options["cwd"]) / relative).write_text("unexpected change")
                    return subprocess.CompletedProcess(
                        command, 0, json.dumps(lint_payload()), ""
                    )

                with (
                    self.subTest(case=case["id"], relative=relative),
                    mock.patch.object(pilot.subprocess, "run", side_effect=invoke),
                    self.assertRaisesRegex(
                        pilot.PilotError, "changed input/configuration/state"
                    ),
                ):
                    pilot.run_case(Path(sys.executable), case, 2)


if __name__ == "__main__":
    unittest.main()
