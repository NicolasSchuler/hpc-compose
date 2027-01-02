"""Unit tests for scripts/doctor_dev.py."""

from __future__ import annotations

import io
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import doctor_dev  # noqa: E402  # standalone scripts directory added to sys.path above


def _sample_justfile() -> str:
    return (
        'RUST_TOOLCHAIN_VERSION := "1.100.1"\n'
        'MDBOOK_VERSION := "0.5.4"\n'
        'LYCHEE_VERSION := "0.23.0"\n'
        'PA11Y_CI_VERSION := "4.0.1"\n'
        'ACTIONLINT_VERSION := "1.7.12"\n'
        'TYPOS_VERSION := "1.28.4"\n'
        'MARKDOWNLINT_CLI2_VERSION := "0.14.0"\n'
        'SHELLCHECK_VERSION := "0.12.0"\n'
        'RUFF_VERSION := "0.17.8"\n'
        'CARGO_DENY_VERSION := "0.19.9"\n'
        'CARGO_LLVM_COV_VERSION := "0.8.7"\n'
        'CARGO_NEXTEST_VERSION := "0.9.152"\n'
    )


class DoctorDevTests(unittest.TestCase):
    def test_parses_real_justfile_version_pins_completely(self) -> None:
        pins = doctor_dev.parse_justfile_version_pins(
            (REPO_ROOT / "justfile").read_text(encoding="utf-8")
        )
        for spec in doctor_dev.TOOL_SPECS:
            self.assertIn(spec.pin_var, pins)
            self.assertRegex(pins[spec.pin_var], r"^\d+\.\d+\.\d+$")

    def test_rejects_duplicate_version_pin(self) -> None:
        with self.assertRaises(ValueError):
            doctor_dev.parse_justfile_version_pins(
                'RUFF_VERSION := "0.17.8"\nRUFF_VERSION := "0.17.9"\n'
            )

    def test_reports_ok_drift_and_missing_tools(self) -> None:
        fake_outputs = {
            ("rustc", "--version"): (0, "rustc 1.100.1 (abc 2026-12-01)\n", ""),
            ("actionlint", "--version"): (0, "1.7.12\n", ""),
            ("shellcheck", "--version"): (0, "version: 0.11.0\n", ""),
            ("ruff", "--version"): (0, "ruff 0.17.8\n", ""),
            ("mdbook", "--version"): (0, "mdbook v0.5.4\n", ""),
            ("lychee", "--version"): (0, "lychee 0.23.0\n", ""),
            ("typos", "--version"): (0, "typos-cli 1.28.4\n", ""),
            ("pa11y-ci", "--version"): (0, "4.0.1\n", ""),
            ("markdownlint-cli2", "--help"): (0, "markdownlint-cli2 v0.14.0\n", ""),
            ("cargo", "deny", "--version"): (0, "cargo-deny 0.19.9\n", ""),
            ("cargo", "llvm-cov", "--version"): (1, "", "error: no such command: llvm-cov\n"),
            ("cargo", "nextest", "--version"): (0, "cargo-nextest 0.9.152\n", ""),
        }

        def fake_which(binary: str) -> str | None:
            return None if binary == "typos" else f"/usr/bin/{binary}"

        def fake_run(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
            if cmd[:1] == ["git"]:
                return subprocess.CompletedProcess(cmd, 0, ".githooks\n", "")
            rc, stdout, stderr = fake_outputs[tuple(cmd)]
            return subprocess.CompletedProcess(cmd, rc, stdout, stderr)

        with tempfile.TemporaryDirectory() as tmp:
            jf = Path(tmp) / "justfile"
            jf.write_text(_sample_justfile(), encoding="utf-8")
            out = io.StringIO()
            with (
                patch("doctor_dev.shutil.which", side_effect=fake_which),
                patch("doctor_dev.subprocess.run", side_effect=fake_run),
                patch("sys.stdout", out),
            ):
                rc = doctor_dev.main(["--justfile", str(jf)])
            self.assertEqual(rc, 0)
            text = out.getvalue()
            self.assertIn("rustc                1.100.1      1.100.1        ok", text)
            self.assertIn("shellcheck           0.12.0       0.11.0         drift", text)
            self.assertIn("typos                1.28.4       -              missing", text)
            self.assertIn("cargo-llvm-cov       0.8.7        -              missing", text)
            self.assertIn("git core.hooksPath = .githooks", text)
            self.assertIn("Summary: 1 drifted, 2 missing", text)

    def test_fails_when_justfile_missing_required_pin(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            jf = Path(tmp) / "justfile"
            jf.write_text('RUST_TOOLCHAIN_VERSION := "1.100.1"\n', encoding="utf-8")
            err = io.StringIO()
            with patch("sys.stderr", err):
                rc = doctor_dev.main(["--justfile", str(jf)])
            self.assertEqual(rc, 1)
            self.assertIn("missing required version pins", err.getvalue())


if __name__ == "__main__":
    unittest.main()
