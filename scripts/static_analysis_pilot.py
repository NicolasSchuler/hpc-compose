#!/usr/bin/env python3
"""Run the bounded, offline static-analysis pilot; emit one JSON report."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures/static-analysis-pilot"
RULES = {
    "HPC010": "Concurrent declared CPU requests",
    "HPC011": "Concurrent declared GPU requests",
    "HPC012": "Injected OpenMP threads exceed CPUs per task",
    "HPC013": "Fixed-delay readiness used by a healthy dependency",
    "raw_options": "Raw Slurm option validation",
    "HPC014": "Controlled submission environment overrides",
}
# hpc-compose codes findings by catalog entry (AP-D22) since the rule registry;
# the pilot keeps the pre-catalog HPC codes. Lint JSON carries them as
# legacy_code, notices in their message prefix ("AP-A11 (HPC014): ...").
NOTICE_LEGACY_CODE = re.compile(r"^AP-[A-J][0-9]+ \((HPC[0-9]+)\):")


# Limitation details name the catalog code of the comparison they affect.
LIMITATION_LEGACY_CODE = {"AP-D22": "HPC010", "AP-E26": "HPC011", "AP-D27": "HPC012"}


def pilot_code(item: dict) -> str | None:
    if item.get("legacy_code"):
        return item["legacy_code"]
    match = NOTICE_LEGACY_CODE.match(item.get("message") or "")
    return match.group(1) if match else item.get("code")


TRACK_RULES = {
    "static": {"HPC010", "HPC011", "HPC012", "HPC013"},
    "raw_options": {"raw_options"},
    "submission_environment": {"HPC014"},
}
GROUPS = {
    "repository": "static",
    "calibration": "static",
    "contextual_calibration": "static",
    "raw_option_calibration": "raw_options",
    "submission_environment_calibration": "submission_environment",
}
DECISIONS = {
    "detected",
    "not_detected",
    "unknown",
    "inapplicable",
    "accepted",
    "rejected",
    "invalid_configuration",
    "execution_failed",
}
TOOL_NAMES = (
    "sbatch",
    "srun",
    "squeue",
    "sacct",
    "scancel",
    "scontrol",
    "sinfo",
    "salloc",
    "sstat",
    "sshare",
    "sprio",
    "enroot",
    "apptainer",
    "singularity",
    "docker",
    "podman",
    "hf",
)


class PilotError(Exception):
    """An invalid input or an unsuccessful pilot invocation."""


class Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        raise PilotError(message)


def read_json(path: Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, ValueError) as error:
        raise PilotError(f"cannot read JSON from {path}: {error}") from error


def nonempty(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def local_path(value: str, root: Path | None = None) -> Path:
    """Resolve an explicitly named input, never walking through symlinks."""
    if (
        not nonempty(value)
        or Path(value).is_absolute()
        or any(part in ("", ".", "..") for part in value.split("/"))
        or "\\" in value
    ):
        raise PilotError("input paths must be normalized repository-relative paths")
    source = ROOT if root is None else root
    for part in Path(value).parts:
        source /= part
        if source.is_symlink():
            raise PilotError(f"symlink inputs are not allowed: {value}")
    if not source.is_file() or not source.resolve().is_relative_to(ROOT.resolve()):
        raise PilotError(f"input must be an existing repository file: {value}")
    return source


def case_inputs(case: dict) -> dict[str, Path]:
    """Only declared files are copied; neither directories nor dependencies are swept."""
    source = local_path(case.get("path"))
    context = case.get("context")
    if context is None:
        return {"compose.yaml": source}
    if not isinstance(context, dict) or set(context) != {"root", "files"}:
        raise PilotError(f"{case['id']}: context requires root and files")
    root = context["root"]
    files = context["files"]
    if not nonempty(root) or not isinstance(files, list) or not files:
        raise PilotError(
            f"{case['id']}: context root and a nonempty files list required"
        )
    inputs = {}
    for relative in files:
        # Validate both the bundle location and the relative destination.
        path = local_path(relative, ROOT / root)
        local_path(f"{root}/{relative}")
        if relative in inputs:
            raise PilotError(f"{case['id']}: duplicate context input: {relative}")
        if relative == ".env" or relative.endswith(("/.env", "settings.toml")):
            raise PilotError("ambient .env and settings files are outside this pilot")
        inputs[relative] = path
    if source not in inputs.values():
        raise PilotError(f"{case['id']}: context files must include the case path")
    return inputs


def load_cases(path: Path) -> list[dict]:
    payload = read_json(path)
    cases = payload.get("cases") if isinstance(payload, dict) else None
    if not isinstance(cases, list) or not cases:
        raise PilotError("cases input must contain a nonempty cases array")
    seen = set()
    for case in cases:
        if not isinstance(case, dict) or not nonempty(case.get("id")):
            raise PilotError("each case needs a nonempty id")
        name = case["id"]
        if name in seen:
            raise PilotError(f"duplicate case: {name}")
        seen.add(name)
        if not isinstance(case.get("group"), str) or case["group"] not in GROUPS:
            raise PilotError(f"{name}: unknown case group")
        case_inputs(case)
        track = GROUPS[case["group"]]
        if case.get("context") and case["group"] != "contextual_calibration":
            raise PilotError(f"{name}: context bundles require contextual_calibration")
        environment = case.get("environment", {})
        if not isinstance(environment, dict) or any(
            not isinstance(key, str)
            or re.fullmatch(r"SBATCH_[A-Z0-9_]+", key) is None
            or not isinstance(value, str)
            or "\x00" in value
            for key, value in environment.items()
        ):
            raise PilotError(
                f"{name}: only literal SBATCH_* environment inputs are allowed"
            )
        if environment and track != "submission_environment":
            raise PilotError(f"{name}: submission environment requires its own track")
        entries = case.get("rules")
        if not isinstance(entries, dict) or set(entries) != TRACK_RULES[track]:
            raise PilotError(
                f"{name}: specify applicability for every rule in this track"
            )
        for rule, entry in entries.items():
            if (
                not isinstance(entry, dict)
                or entry.get("applicability") not in ("eligible", "inapplicable")
                or not nonempty(entry.get("reason"))
            ):
                raise PilotError(f"{name}/{rule}: applicability and reason required")
            if case["group"] != "repository":
                permitted = (
                    {"accepted", "rejected"}
                    if track == "raw_options"
                    else {"detected", "not_detected", "unknown", "inapplicable"}
                )
                if (
                    not isinstance(entry.get("expected"), str)
                    or entry["expected"] not in permitted
                ):
                    raise PilotError(f"{name}/{rule}: calibration expectation required")
                if (entry["expected"] == "inapplicable") != (
                    entry["applicability"] == "inapplicable"
                ):
                    raise PilotError(
                        f"{name}/{rule}: expectation conflicts with applicability"
                    )
            elif "expected" in entry:
                raise PilotError(
                    f"{name}/{rule}: repository inputs have no test oracle"
                )
        diagnostic = case.get("expected_rejection")
        if entries.get("raw_options", {}).get("expected") == "rejected":
            if not isinstance(diagnostic, dict) or not all(
                nonempty(diagnostic.get(key)) for key in ("code", "field", "message")
            ):
                raise PilotError(
                    f"{name}: rejected controls require code, field and message"
                )
        elif diagnostic is not None:
            raise PilotError(
                f"{name}: rejection evidence is only valid for rejection controls"
            )
    return cases


def load_labels(path: Path | None, cases: list[dict]) -> tuple[dict | None, dict]:
    if path is None:
        return None, {}
    payload = read_json(path)
    if not isinstance(payload, dict) or not isinstance(payload.get("labels"), list):
        raise PilotError("labels input must contain a labels array")
    reference = payload.get("reference")
    if reference is None and not payload["labels"]:
        return None, {}
    if not payload["labels"]:
        raise PilotError(
            "adjudication metadata requires at least one supplied human label"
        )
    if not isinstance(reference, dict) or (
        reference.get("kind") != "independent_human_adjudication"
        or reference.get("independent_of_tool_output") is not True
        or reference.get("independent_of_calibration_expectations") is not True
        or not nonempty(reference.get("adjudicator"))
        or not nonempty(reference.get("procedure"))
        or not isinstance(reference.get("reviewers"), list)
        or not reference["reviewers"]
        or not all(nonempty(person) for person in reference["reviewers"])
    ):
        raise PilotError(
            "accuracy requires explicitly independent human adjudication metadata"
        )
    try:
        recorded = reference["date"]
        if date.fromisoformat(recorded).isoformat() != recorded:
            raise ValueError("date must be YYYY-MM-DD")
    except (KeyError, TypeError, ValueError) as error:
        raise PilotError("reference date must be YYYY-MM-DD") from error
    by_id = {case["id"]: case for case in cases}
    labels = {}
    for entry in payload["labels"]:
        if not isinstance(entry, dict):
            raise PilotError("each human label must be an object")
        name, rule = entry.get("case"), entry.get("rule")
        if (
            not isinstance(name, str)
            or name not in by_id
            or not isinstance(rule, str)
            or rule not in by_id[name]["rules"]
        ):
            raise PilotError("human label refers to an unknown case or rule")
        key = (name, rule)
        if key in labels:
            raise PilotError(f"duplicate human label: {name}/{rule}")
        if entry.get("label") not in (
            "positive",
            "negative",
            "unresolved",
            "inapplicable",
        ):
            raise PilotError(f"{name}/{rule}: invalid human label")
        if not nonempty(entry.get("evidence")):
            raise PilotError(f"{name}/{rule}: label evidence is required")
        if (
            by_id[name]["rules"][rule]["applicability"] == "inapplicable"
            and entry["label"] != "inapplicable"
        ):
            raise PilotError(
                f"{name}/{rule}: revise case applicability before labelling eligible"
            )
        labels[key] = entry
    return reference, labels


def validate_lint(payload) -> None:
    if not isinstance(payload, dict) or payload.get("schema_version") != 2:
        raise PilotError("lint output must be a schema_version 2 object")
    if (
        not isinstance(payload.get("findings"), list)
        or not isinstance(payload.get("limitations"), list)
        or not all(isinstance(item, str) for item in payload["limitations"])
    ):
        raise PilotError("lint output is missing valid findings or limitations arrays")
    for finding in payload["findings"]:
        if not isinstance(finding, dict) or not nonempty(finding.get("code")):
            raise PilotError("invalid lint finding")
    if payload.get("error_count") != 0 or payload.get("passed") is not True:
        raise PilotError("lint did not pass with --allow-warnings")
    if payload.get("applied_fixes", []):
        raise PilotError("lint unexpectedly reported applied fixes")
    details = payload.get("limitation_details")
    if details is not None:
        if not isinstance(details, list):
            raise PilotError("invalid limitation_details array")
        for detail in details:
            if not isinstance(detail, dict) or not all(
                nonempty(detail.get(field))
                for field in ("code", "rule", "field", "message", "recommendation")
            ):
                raise PilotError("invalid structured limitation")


def snapshot(directory: Path) -> dict[str, bytes | None]:
    files = {}
    for path in directory.rglob("*"):
        if path.is_symlink():
            raise PilotError("analysis unexpectedly created a symlink")
        files[str(path.relative_to(directory))] = (
            None if path.is_dir() else path.read_bytes()
        )
    return files


def parse_stdout(result: subprocess.CompletedProcess) -> dict:
    try:
        payload = json.loads(result.stdout)
    except ValueError as error:
        raise PilotError("child stdout is not exactly one JSON document") from error
    # lint is version 2 (catalog codes); the other commands are version 1.
    if not isinstance(payload, dict) or payload.get("schema_version") not in (1, 2):
        raise PilotError("child output must be a versioned object")
    return payload


def run_case(binary: Path, case: dict, timeout: float) -> dict:
    submission = GROUPS[case["group"]] == "submission_environment"
    inputs = case_inputs(case)
    with tempfile.TemporaryDirectory(prefix="hpc-compose-static-pilot-") as directory:
        sandbox = Path(directory)
        work = sandbox / "work"
        work.mkdir()
        originals = {
            relative: source.read_bytes() for relative, source in inputs.items()
        }
        compose = None
        for relative, source in inputs.items():
            destination = work / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(originals[relative])
            if source == ROOT / case["path"]:
                compose = destination
        assert compose is not None
        # Discovery walks to the filesystem root. A neutral local profile stops
        # ancestor profiles from supplying undeclared site facts.
        profile = work / ".hpc-compose/cluster.toml"
        if not profile.exists():
            profile.parent.mkdir(parents=True, exist_ok=True)
            profile.write_text("schema_version = 1\n", encoding="utf-8")
        home = sandbox / "home"
        home.mkdir()
        tool_dir = sandbox / "tools"
        tool_dir.mkdir()
        # Every scheduler/runtime executable on PATH is an inert tripwire.
        for name in TOOL_NAMES:
            tool = tool_dir / name
            tool.write_text(
                '#!/bin/sh\nprintf "%s\\n" "$0" >> "$HOME/unexpected-tool"\nexit 97\n',
                encoding="utf-8",
            )
            tool.chmod(0o700)
        environment = {
            "PATH": str(tool_dir),
            "LANG": "C",
            "LC_ALL": "C",
            "NO_COLOR": "1",
            "HOME": str(home),
            "XDG_CONFIG_HOME": str(home),
            **case.get("environment", {}),
        }
        if "LLVM_PROFILE_FILE" in os.environ:
            environment["LLVM_PROFILE_FILE"] = os.environ["LLVM_PROFILE_FILE"]
        preview = work / "pilot-preview.sbatch"
        command = [
            str(binary),
            "--offline",
            "--settings-file",
            os.devnull,
            "up" if submission else "lint",
            "--file",
            str(compose),
            "--format",
            "json",
        ]
        if submission:
            command.extend(["--dry-run", "--script-out", str(preview)])
            for name in ("sbatch", "srun", "enroot", "apptainer", "singularity"):
                command.extend([f"--{name}-bin", str(tool_dir / name)])
        else:
            command.append("--allow-warnings")
        before = snapshot(sandbox)
        try:
            result = subprocess.run(
                command,
                cwd=work,
                env=environment,
                capture_output=True,
                text=True,
                encoding="utf-8",
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            raise PilotError(f"analysis exceeded {timeout:g} seconds") from error
        except (OSError, UnicodeError) as error:
            raise PilotError(f"could not execute analysis: {error}") from error
        after = snapshot(sandbox)
        if submission:
            after.pop(str(preview.relative_to(sandbox)), None)
        if after != before:
            raise PilotError(
                "analysis changed input/configuration/state or invoked a forbidden tool"
            )
        for relative, source in inputs.items():
            if source.read_bytes() != originals[relative]:
                raise PilotError(f"analysis changed source input: {source}")
        diagnostic = re.search(
            r"(?m)^hpc_compose::(?:spec::[a-z_]+|error)\s*$", result.stderr
        )
        if result.returncode == 2 and diagnostic and not result.stdout.strip():
            return {
                "outcome": "rejected",
                "diagnostic_code": diagnostic.group().strip(),
                "exit_code": 2,
                "findings": [],
                "limitations": [],
                "limitation_details": [],
                "stderr": result.stderr.strip(),
            }
        if result.returncode != 0:
            raise PilotError(
                f"analysis exited {result.returncode}: {result.stderr.strip()[:2000]}"
            )
        payload = parse_stdout(result)
        if submission:
            if (
                payload.get("dry_run") is not True
                or any(
                    payload.get(key) is not False
                    for key in ("submitted", "launched", "tracking_persisted")
                )
                or payload.get("job_id") is not None
                or not preview.is_file()
            ):
                raise PilotError(
                    "submission preview did not confirm dry-run-only behavior"
                )
            try:
                notices = [
                    json.loads(line)
                    for line in result.stderr.splitlines()
                    if line.strip()
                ]
            except ValueError as error:
                raise PilotError(
                    "submission stderr is not JSON notice lines"
                ) from error
            if any(
                not isinstance(notice, dict)
                or notice.get("schema_version") != 1
                or notice.get("level") not in ("warning", "notice")
                or not nonempty(notice.get("message"))
                for notice in notices
            ):
                raise PilotError(
                    "submission emitted invalid or error diagnostic notices"
                )
            return {
                "outcome": "analyzed",
                "exit_code": 0,
                "findings": [
                    notice for notice in notices if pilot_code(notice) == "HPC014"
                ],
                "limitations": [],
                "limitation_details": [],
                "stderr": result.stderr.strip(),
                "preview": {
                    key: payload[key]
                    for key in (
                        "dry_run",
                        "submitted",
                        "launched",
                        "tracking_persisted",
                    )
                },
                "notices": notices,
            }
        validate_lint(payload)
        return {
            "outcome": "analyzed",
            "exit_code": 0,
            "findings": payload["findings"],
            "limitations": payload["limitations"],
            "limitation_details": payload.get("limitation_details"),
            "stderr": result.stderr.strip(),
        }


def classify(case: dict, lint: dict | None, error: str | None, labels: dict) -> dict:
    decisions = {}
    for rule, entry in case["rules"].items():
        label = labels.get((case["id"], rule))
        findings = (
            []
            if lint is None
            else [item for item in lint["findings"] if pilot_code(item) == rule]
        )
        details = (
            []
            if lint is None
            else [
                item
                for item in lint["limitation_details"] or []
                if LIMITATION_LEGACY_CODE.get(item["rule"], item["rule"]) == rule
            ]
        )
        legacy = bool(
            lint and lint["limitations"] and lint["limitation_details"] is None
        )
        inapplicable = entry["applicability"] == "inapplicable" or (
            label is not None and label["label"] == "inapplicable"
        )
        if inapplicable:
            status = "inapplicable"
        elif error:
            status = "execution_failed"
        elif lint and lint.get("outcome") == "rejected":
            status = "rejected" if rule == "raw_options" else "invalid_configuration"
        elif rule == "raw_options":
            status = "accepted"
        elif findings:
            status = "detected"
        elif details or legacy:
            status = "unknown"
        else:
            status = "not_detected"
        reasons = sorted({item["code"] for item in details})
        if error and not inapplicable:
            reasons.append("analysis_failed")
        if status == "invalid_configuration":
            reasons.append("configuration_rejected")
        if legacy and not inapplicable:
            reasons.append("legacy_limitations_unattributed")
        decision = {
            "status": status,
            "declared_applicability": entry["applicability"],
            "applicability_reason": entry["reason"],
            "finding_instances": len(findings),
            "limitation_reasons": reasons,
            "human_label": label,
        }
        if "expected" in entry:
            decision["calibration_expected"] = entry["expected"]
            decision["calibration_matches"] = status == entry["expected"]
            rejection = case.get("expected_rejection")
            if rejection and status == "rejected":
                matches = (
                    lint["diagnostic_code"] == rejection["code"]
                    and rejection["field"] in lint["stderr"]
                    and rejection["message"] in lint["stderr"]
                )
                decision["rejection_evidence_matches"] = matches
                decision["calibration_matches"] = matches
        decisions[rule] = decision
    return decisions


def fraction(numerator: int, denominator: int) -> dict:
    return {
        "numerator": numerator,
        "denominator": denominator,
        "value": numerator / denominator if denominator else None,
    }


def summarize(results: list[dict], reference: dict | None) -> dict:
    summary = {}
    for group, track in GROUPS.items():
        rows = [result for result in results if result["group"] == group]
        per_rule = {}
        for rule, title in RULES.items():
            if rule not in TRACK_RULES[track]:
                continue
            decisions = [row["rules"][rule] for row in rows]
            counts = Counter(item["status"] for item in decisions)
            eligible = len(rows) - counts["inapplicable"]
            unresolved_reasons = Counter(
                reason
                for item in decisions
                if item["status"] == "unknown"
                for reason in item["limitation_reasons"]
            )
            metrics = None
            if reference is not None:
                matrix = Counter()
                for item in decisions:
                    if item["status"] == "inapplicable":
                        continue
                    label = (item["human_label"] or {}).get("label", "unlabelled")
                    matrix[label] += 1
                    outcome = {"rejected": "detected", "accepted": "not_detected"}.get(
                        item["status"], item["status"]
                    )
                    matrix[(label, outcome)] += 1
                tp = matrix[("positive", "detected")]
                fp = matrix[("negative", "detected")]
                metrics = {
                    "positive": matrix["positive"],
                    "negative": matrix["negative"],
                    "unresolved": matrix["unresolved"],
                    "unlabelled": matrix["unlabelled"],
                    "true_positive": tp,
                    "false_positive": fp,
                    "true_negative": matrix[("negative", "not_detected")],
                    "false_negative_decided": matrix[("positive", "not_detected")],
                    "positive_unknown": matrix[("positive", "unknown")],
                    "negative_unknown": matrix[("negative", "unknown")],
                    "positive_execution_failed": matrix[
                        ("positive", "execution_failed")
                    ],
                    "negative_execution_failed": matrix[
                        ("negative", "execution_failed")
                    ],
                    "positive_invalid_configuration": matrix[
                        ("positive", "invalid_configuration")
                    ],
                    "negative_invalid_configuration": matrix[
                        ("negative", "invalid_configuration")
                    ],
                    "detections_without_resolved_label": (
                        matrix[("unresolved", "detected")]
                        + matrix[("unlabelled", "detected")]
                    ),
                    "resolved_label_coverage": fraction(
                        matrix["positive"] + matrix["negative"], eligible
                    ),
                    "precision": fraction(tp, tp + fp),
                    "recall_all_positives": fraction(tp, matrix["positive"]),
                }
            per_rule[rule] = {
                "name": title,
                "cases": len(rows),
                "eligible": eligible,
                **{status: counts[status] for status in sorted(DECISIONS)},
                "finding_instances": sum(
                    item["finding_instances"] for item in decisions
                ),
                "detected_with_limitations": sum(
                    item["status"] == "detected" and bool(item["limitation_reasons"])
                    for item in decisions
                ),
                "unknown_reasons": dict(sorted(unresolved_reasons.items())),
                "decision_coverage": fraction(
                    sum(
                        counts[status]
                        for status in (
                            "detected",
                            "not_detected",
                            "accepted",
                            "rejected",
                        )
                    ),
                    eligible,
                ),
                "independent_accuracy": metrics,
            }
        summary[group] = per_rule
    return summary


def main(argv: list[str] | None = None) -> int:
    try:
        parser = Parser(description=__doc__)
        parser.add_argument(
            "--binary", type=Path, default=ROOT / "target/debug/hpc-compose"
        )
        parser.add_argument("--cases", type=Path, default=FIXTURES / "cases.json")
        parser.add_argument("--labels", type=Path)
        parser.add_argument(
            "--timeout",
            type=float,
            default=30.0,
            help="seconds per analysis invocation",
        )
        args = parser.parse_args(argv)
        if not math.isfinite(args.timeout) or args.timeout <= 0:
            raise PilotError("timeout must be a finite positive number")
        binary = args.binary.resolve()
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise PilotError(
                f"binary is missing or not executable: {binary}; build it first"
            )
        cases = load_cases(args.cases)
        reference, labels = load_labels(args.labels, cases)

        def execute_case(case: dict) -> dict:
            lint, error = None, None
            try:
                lint = run_case(binary, case, args.timeout)
            except (PilotError, OSError) as failure:
                error = str(failure)
            return {
                "id": case["id"],
                "group": case["group"],
                "track": GROUPS[case["group"]],
                "path": case["path"],
                "context": case.get("context"),
                "environment_names": sorted(case.get("environment", {})),
                "error": error,
                "lint": lint,
                "rules": classify(case, lint, error, labels),
            }

        workers = min(len(cases), max(1, min(8, os.cpu_count() or 1)))
        with ThreadPoolExecutor(max_workers=workers) as executor:
            results = list(executor.map(execute_case, cases))
        mismatches = [
            {
                "case": row["id"],
                "rule": rule,
                "expected": entry["calibration_expected"],
                "observed": entry["status"],
            }
            for row in results
            for rule, entry in row["rules"].items()
            if entry.get("calibration_matches") is False
        ]
        failed = any(row["error"] for row in results)
        report = {
            "status": "error"
            if failed
            else "calibration_mismatch"
            if mismatches
            else "ok",
            "unit": "one specification per rule; warning instances reported separately",
            "binary": str(binary),
            "cases_file": str(args.cases.resolve()),
            "execution": "offline lint and controlled up --dry-run; isolated declared copies; no preparation or submission",
            "tracks": {
                track: {
                    "cases": sum(row["track"] == track for row in results),
                    "rules": sorted(rules),
                    "execution_failures": sum(
                        row["track"] == track and row["error"] is not None
                        for row in results
                    ),
                    "invalid_configurations": sum(
                        row["track"] == track
                        and (row["lint"] or {}).get("outcome") == "rejected"
                        for row in results
                    ),
                }
                for track, rules in TRACK_RULES.items()
            },
            "reference": reference,
            "human_validation": "externally supplied" if reference else "pending",
            "summary": summarize(results, reference),
            "calibration_mismatches": mismatches,
            "cases": results,
        }
        exit_code = 2 if failed else 1 if mismatches else 0
    except (PilotError, OSError, UnicodeError) as error:
        report, exit_code = {"status": "error", "error": str(error)}, 2
    print(json.dumps(report, indent=2, allow_nan=False))
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
