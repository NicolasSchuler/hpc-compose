"""Unit tests for the artifact-check subcommands of scripts/benchmark/verify_integrity.py."""

from __future__ import annotations

import hashlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts" / "benchmark"))

import verify_integrity  # noqa: E402  # benchmark scripts directory added to sys.path above


class VerifyIntegritySubcommandTests(unittest.TestCase):
    def test_verify_manifest_accepts_matching_digests_and_rejects_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            extract = root / "extracted"
            (extract / "archive").mkdir(parents=True)
            local_file = root / "data.txt"
            local_file.write_bytes(b"hello\n")
            archive_file = extract / "archive" / "nested.txt"
            archive_file.write_bytes(b"nested\n")

            local_sha = hashlib.sha256(b"hello\n").hexdigest()
            archive_sha = hashlib.sha256(b"nested\n").hexdigest()
            manifest = root / "SHA256SUMS"
            manifest.write_text(
                f"{local_sha}  ./data.txt\n{archive_sha}  archive/nested.txt\n",
                encoding="utf-8",
            )

            out = io.StringIO()
            with patch("sys.stdout", out):
                rc = verify_integrity.main(
                    [
                        "verify-manifest",
                        "--base-dir",
                        str(root),
                        "--manifest",
                        str(manifest),
                        "--extract-root",
                        str(extract),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertIn("verified 2 SHA-256 entries", out.getvalue())

            # Tamper one byte via tamper-byte subcommand and verify mismatch fails.
            self.assertEqual(verify_integrity.main(["tamper-byte", str(local_file)]), 0)
            err = io.StringIO()
            with patch("sys.stderr", err):
                rc_bad = verify_integrity.main(
                    [
                        "verify-manifest",
                        "--base-dir",
                        str(root),
                        "--manifest",
                        str(manifest),
                        "--extract-root",
                        str(extract),
                    ]
                )
            self.assertEqual(rc_bad, 1)
            self.assertIn("MISMATCH", err.getvalue())

    def test_check_offline_replay_and_check_drill_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            j205 = root / "j205.json"
            j194 = root / "j194.json"
            diff = root / "diff.json"
            j205.write_text(
                json.dumps({"phases": {"phases": [{"name": "a"}, {"name": "b"}, {"name": "c"}]}}),
                encoding="utf-8",
            )
            j194.write_text(json.dumps({"gpu_energy_basis": "outage_excluded"}), encoding="utf-8")
            diff.write_text(json.dumps({"runs": [{"id": "205"}, {"id": "206"}]}), encoding="utf-8")

            out = io.StringIO()
            with patch("sys.stdout", out):
                rc = verify_integrity.main(
                    [
                        "check-offline-replay",
                        "--job205",
                        str(j205),
                        "--job194",
                        str(j194),
                        "--diff",
                        str(diff),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertIn("Job 205: 3 phases", out.getvalue())

            drill_report = root / "drills.json"
            drill_report.write_text(
                json.dumps(
                    {
                        "all_passed": True,
                        "reps": 2,
                        "drills": [{"id": f"d{i}"} for i in range(5)],
                    }
                ),
                encoding="utf-8",
            )
            out2 = io.StringIO()
            with patch("sys.stdout", out2):
                rc2 = verify_integrity.main(
                    ["check-drill-report", str(drill_report), "--expect-drills", "5"]
                )
            self.assertEqual(rc2, 0)
            self.assertIn("5 drills", out2.getvalue())

    def test_check_schemas_and_scan_leaks(self) -> None:
        out = io.StringIO()
        with patch("sys.stdout", out):
            rc = verify_integrity.main(
                [
                    "check-schemas",
                    "--schema-dir",
                    str(REPO_ROOT / "schema"),
                    "--policy-file",
                    str(REPO_ROOT / "agent-command-policy.json"),
                    "--min-outputs",
                    "53",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertIn("output schemas + 5 core schema/policy files", out.getvalue())

        err = io.StringIO()
        with patch("sys.stderr", err):
            rc_too_few = verify_integrity.main(
                [
                    "check-schemas",
                    "--schema-dir",
                    str(REPO_ROOT / "schema"),
                    "--policy-file",
                    str(REPO_ROOT / "agent-command-policy.json"),
                    "--expect-outputs",
                    "1",
                ]
            )
        self.assertEqual(rc_too_few, 1)
        self.assertIn("expected 1 output schemas", err.getvalue())

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            clean = root / "clean.txt"
            clean.write_text("/home/researcher/work\n/Users/user/repo\n", encoding="utf-8")
            out_clean = io.StringIO()
            with patch("sys.stdout", out_clean):
                self.assertEqual(verify_integrity.main(["scan-leaks", str(root)]), 0)

            leaked = root / "leak.txt"
            leaked.write_text("GPU-11112222-3333-4444-5555-666677778888\n", encoding="utf-8")
            err = io.StringIO()
            with patch("sys.stderr", err):
                self.assertEqual(verify_integrity.main(["scan-leaks", str(root)]), 1)
            self.assertIn("raw_gpu_uuid", err.getvalue())


if __name__ == "__main__":
    unittest.main()
