#!/usr/bin/env python3

from __future__ import annotations

import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
UPDATE_FORMULA_SCRIPT = REPO_ROOT / "scripts" / "update_homebrew_formula.py"
RENDER_NOTES_SCRIPT = REPO_ROOT / "scripts" / "render_release_notes.py"
COMMITTED_FORMULA = REPO_ROOT / "Formula" / "hpc-compose.rb"
RELEASE_TEMPLATE = REPO_ROOT / ".github" / "RELEASE_TEMPLATE.md"

VALID_SHA = "0123456789abcdef" * 4


class UpdateHomebrewFormulaTests(unittest.TestCase):
    def _run_formula(self, *extra_args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(UPDATE_FORMULA_SCRIPT), *extra_args],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_rendered_formula_matches_committed_formula(self) -> None:
        committed = COMMITTED_FORMULA.read_text(encoding="utf-8")
        versions = set(re.findall(r"/releases/download/v(\d+\.\d+\.\d+)/", committed))
        self.assertEqual(len(versions), 1, f"expected single release version in {COMMITTED_FORMULA}")
        version = next(iter(versions))
        shas = re.findall(r'sha256 "([0-9a-f]{64})"', committed)
        self.assertEqual(len(shas), 4, f"expected 4 sha256 entries in {COMMITTED_FORMULA}")

        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = Path(tmpdir) / "hpc-compose.rb"
            result = self._run_formula(
                "--version",
                version,
                "--arm64-sha256",
                shas[0],
                "--x86-64-sha256",
                shas[1],
                "--linux-arm64-sha256",
                shas[2],
                "--linux-x86-64-sha256",
                shas[3],
                "--output",
                str(out_path),
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(out_path.read_text(encoding="utf-8"), committed)

    def test_rejects_invalid_version_values(self) -> None:
        bad_versions = [
            "v0.5.2",
            "0.5",
            "0.5.2.1",
            "0.5.2-rc1",
            "0.5.x",
            "",
            "0.5.2\n",
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = Path(tmpdir) / "hpc-compose.rb"
            for bad in bad_versions:
                with self.subTest(version=bad):
                    result = self._run_formula(
                        "--version",
                        bad,
                        "--arm64-sha256",
                        VALID_SHA,
                        "--x86-64-sha256",
                        VALID_SHA,
                        "--linux-arm64-sha256",
                        VALID_SHA,
                        "--linux-x86-64-sha256",
                        VALID_SHA,
                        "--output",
                        str(out_path),
                    )
                    self.assertNotEqual(result.returncode, 0, f"version {bad!r} must be rejected")
                    self.assertIn("invalid version", result.stderr)
                    self.assertFalse(out_path.exists())

    def test_rejects_invalid_sha256_on_every_platform_flag(self) -> None:
        sha_flags = [
            "--arm64-sha256",
            "--x86-64-sha256",
            "--linux-arm64-sha256",
            "--linux-x86-64-sha256",
        ]
        bad_shas = [
            "short",
            VALID_SHA[:-1],  # 63 chars
            VALID_SHA + "0",  # 65 chars
            VALID_SHA.upper(),  # uppercase hex
            "g" * 64,  # non-hex
            VALID_SHA[:-1] + " ",  # trailing space
            'abc" && evil',
        ]
        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = Path(tmpdir) / "hpc-compose.rb"
            for flag in sha_flags:
                for bad in bad_shas:
                    with self.subTest(flag=flag, sha=bad):
                        args = ["--version", "0.5.3", "--output", str(out_path)]
                        for candidate in sha_flags:
                            args.extend([candidate, bad if candidate == flag else VALID_SHA])
                        result = self._run_formula(*args)
                        self.assertNotEqual(
                            result.returncode,
                            0,
                            f"{flag}={bad!r} must be rejected",
                        )
                        self.assertIn("invalid SHA-256", result.stderr)
                        self.assertFalse(out_path.exists())


class RenderReleaseNotesTests(unittest.TestCase):
    def _run_render(self, *extra_args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(RENDER_NOTES_SCRIPT), *extra_args],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_renders_release_template_with_assets_and_curated_notes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            assets = tmp / "assets.txt"
            assets.write_text(
                "\n  hpc-compose-v0.5.3-aarch64-apple-darwin.tar.gz  \n\n"
                "hpc-compose-v0.5.3-x86_64-unknown-linux-musl.tar.gz\n"
                "SHA256SUMS\n",
                encoding="utf-8",
            )
            notes = tmp / "notes.md"
            notes.write_text("  - Unified miette spec diagnostics\n  - Integer slurm.time support\n", encoding="utf-8")
            output = tmp / "rendered.md"

            result = self._run_render(
                "--template",
                str(RELEASE_TEMPLATE),
                "--tag",
                "v0.5.3",
                "--repo",
                "NicolasSchuler/hpc-compose",
                "--assets",
                str(assets),
                "--notes-file",
                str(notes),
                "--output",
                str(output),
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            rendered = output.read_text(encoding="utf-8")
            self.assertIn("# hpc-compose v0.5.3", rendered)
            self.assertIn("RELEASE_TAG=v0.5.3", rendered)
            self.assertIn("gh release verify v0.5.3 -R NicolasSchuler/hpc-compose", rendered)
            self.assertIn("- Unified miette spec diagnostics", rendered)
            self.assertIn("- `hpc-compose-v0.5.3-aarch64-apple-darwin.tar.gz`", rendered)
            self.assertIn("- `hpc-compose-v0.5.3-x86_64-unknown-linux-musl.tar.gz`", rendered)
            self.assertIn("- `SHA256SUMS`", rendered)
            for placeholder in ("{{TAG}}", "{{REPO}}", "{{ASSET_LIST}}", "{{CHANGELOG_NOTES}}"):
                self.assertNotIn(placeholder, rendered)

    def test_empty_notes_file_uses_fallback_sentence(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp = Path(tmpdir)
            assets = tmp / "assets.txt"
            assets.write_text("SHA256SUMS\n", encoding="utf-8")
            notes = tmp / "notes.md"
            notes.write_text("   \n\n", encoding="utf-8")
            output = tmp / "rendered.md"

            result = self._run_render(
                "--template",
                str(RELEASE_TEMPLATE),
                "--tag",
                "v0.5.3",
                "--repo",
                "NicolasSchuler/hpc-compose",
                "--assets",
                str(assets),
                "--notes-file",
                str(notes),
                "--output",
                str(output),
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            rendered = output.read_text(encoding="utf-8")
            self.assertIn(
                "See the tagged commit history for the user-visible changes in this release.",
                rendered,
            )


if __name__ == "__main__":
    unittest.main()
