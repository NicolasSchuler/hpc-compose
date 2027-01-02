"""Unit tests for scripts/bump_version.py."""

from __future__ import annotations

import io
import json
import re
import shutil
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import bump_version  # noqa: E402  # standalone scripts directory added to sys.path above

FIXTURE_FILES = (
    "Cargo.toml",
    "companions/hpc-compose-bar/Cargo.toml",
    "companions/hpc-compose-mcp/Cargo.toml",
    "CITATION.cff",
    "codemeta.json",
    ".zenodo.json",
    "skills/hpc-compose/VERSION",
    "docs/theme/index.hbs",
    "README.md",
    "docs/src/installation.md",
    "docs/src/README.md",
    "docs/src/offline-preview.md",
    "docs/src/quickstart.md",
    "Formula/hpc-compose.rb",
    ".github/latest-published-release",
)


def _copy_repo_fixture(dest: Path) -> None:
    for rel in FIXTURE_FILES:
        src = REPO_ROOT / rel
        dst = dest / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)


class TestBumpVersion(unittest.TestCase):
    def test_bumps_all_version_bearing_files_and_leaves_published_release_files_alone(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _copy_repo_fixture(root)
            formula_before = (root / "Formula/hpc-compose.rb").read_text(encoding="utf-8")
            marker_before = (root / ".github/latest-published-release").read_text(
                encoding="utf-8"
            )

            out = io.StringIO()
            with patch("sys.stdout", out):
                rc = bump_version.main(
                    ["0.6.0", "--date", "2027-02-04", "--repo-root", str(root)]
                )
            self.assertEqual(rc, 0, out.getvalue())

            for manifest in bump_version.CARGO_MANIFESTS:
                parsed = tomllib.loads((root / manifest).read_text(encoding="utf-8"))
                self.assertEqual(parsed["package"]["version"], "0.6.0", manifest)
                # Dependency versions must remain untouched.
                self.assertEqual(parsed["dependencies"]["anyhow"], "1.0.100", manifest)

            citation = (root / "CITATION.cff").read_text(encoding="utf-8")
            self.assertIn('version: "0.6.0"\n', citation)
            self.assertIn("date-released: 2027-02-04\n", citation)
            self.assertNotIn('date-released: "', citation)

            codemeta = json.loads((root / "codemeta.json").read_text(encoding="utf-8"))
            self.assertEqual(codemeta["version"], "0.6.0")

            zenodo = json.loads((root / ".zenodo.json").read_text(encoding="utf-8"))
            self.assertEqual(zenodo["version"], "0.6.0")

            self.assertEqual(
                (root / "skills/hpc-compose/VERSION").read_text(encoding="utf-8"),
                "0.6.0\n",
            )

            hbs = (root / "docs/theme/index.hbs").read_text(encoding="utf-8")
            self.assertIn("Built from main (0.6.0 dev)", hbs)
            self.assertIn("<span>latest · </span>0.6.0", hbs)

            readme = (root / "README.md").read_text(encoding="utf-8")
            self.assertIn(
                "https://raw.githubusercontent.com/NicolasSchuler/hpc-compose/v0.6.0/examples/",
                readme,
            )
            self.assertIn("version = {0.6.0},", readme)

            install = (root / "docs/src/installation.md").read_text(encoding="utf-8")
            self.assertIn("substitute your chosen tag for `v0.6.0`", install)
            self.assertIn("RELEASE_TAG=v0.6.0", install)
            self.assertNotIn("RELEASE_TAG=v0.5.", install)

            for doc in bump_version.OPTIONAL_DOC_URLS:
                content = (root / doc).read_text(encoding="utf-8")
                self.assertIn("/hpc-compose/v0.6.0/examples/", content, doc)

            # Published release metadata must not be mutated by local version bumps.
            self.assertEqual(
                (root / "Formula/hpc-compose.rb").read_text(encoding="utf-8"),
                formula_before,
            )
            self.assertEqual(
                (root / ".github/latest-published-release").read_text(encoding="utf-8"),
                marker_before,
            )

            # Re-running with the same version and date is a clean no-op.
            out2 = io.StringIO()
            with patch("sys.stdout", out2):
                rc2 = bump_version.main(
                    ["0.6.0", "--date", "2027-02-04", "--repo-root", str(root)]
                )
            self.assertEqual(rc2, 0)
            self.assertIn("updated 0 file(s)", out2.getvalue())

    def test_handles_quoted_citation_date_and_normalizes_to_unquoted(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _copy_repo_fixture(root)
            cff = root / "CITATION.cff"
            cff.write_text(
                re.sub(
                    r"^date-released:\s*\d{4}-\d{2}-\d{2}$",
                    'date-released: "2026-12-19"',
                    cff.read_text(encoding="utf-8"),
                    flags=re.MULTILINE,
                ),
                encoding="utf-8",
            )
            with patch("sys.stdout", io.StringIO()):
                rc = bump_version.main(
                    ["0.5.5", "--date", "2027-01-15", "--repo-root", str(root)]
                )
            self.assertEqual(rc, 0)
            self.assertIn("date-released: 2027-01-15\n", cff.read_text(encoding="utf-8"))

    def test_dry_run_makes_no_disk_changes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _copy_repo_fixture(root)
            cargo_before = (root / "Cargo.toml").read_bytes()

            out = io.StringIO()
            with patch("sys.stdout", out):
                rc = bump_version.main(
                    ["0.9.0", "--date", "2027-03-01", "--repo-root", str(root), "--dry-run"]
                )
            self.assertEqual(rc, 0)
            self.assertIn("dry-run: would update", out.getvalue())
            self.assertEqual((root / "Cargo.toml").read_bytes(), cargo_before)

    def test_validation_failure_leaves_all_files_untouched(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _copy_repo_fixture(root)
            cargo_before = (root / "Cargo.toml").read_bytes()
            # Corrupt a later file so staging fails after Cargo.toml succeeds.
            (root / ".zenodo.json").write_text('{"title": "no-version"}\n', encoding="utf-8")

            err = io.StringIO()
            with patch("sys.stderr", err):
                rc = bump_version.main(
                    ["0.6.1", "--date", "2027-02-05", "--repo-root", str(root)]
                )
            self.assertEqual(rc, 1)
            self.assertIn(".zenodo.json", err.getvalue())
            self.assertEqual((root / "Cargo.toml").read_bytes(), cargo_before)

    def test_rolls_back_earlier_writes_if_later_atomic_write_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _copy_repo_fixture(root)
            cargo_before = (root / "Cargo.toml").read_bytes()
            citation_before = (root / "CITATION.cff").read_bytes()

            plans = bump_version.plan_updates(root, "0.6.2", "2027-02-06")
            real_write = bump_version._atomic_write
            calls = 0

            def flaky_write(path: Path, payload: bytes, mode: int) -> None:
                nonlocal calls
                calls += 1
                if calls == 3:
                    raise OSError("simulated disk full")
                real_write(path, payload, mode)

            with (
                patch.object(bump_version, "_atomic_write", side_effect=flaky_write),
                self.assertRaises(OSError),
            ):
                bump_version.apply_updates(plans)

            self.assertEqual((root / "Cargo.toml").read_bytes(), cargo_before)
            self.assertEqual((root / "CITATION.cff").read_bytes(), citation_before)

    def test_rejects_invalid_versions_and_dates(self) -> None:
        for bad_ver in ("v0.5.5", "0.5", "0.5.5-rc1", "0.5.5.1", ""):
            with self.subTest(version=bad_ver):
                with patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as ctx:
                    bump_version.parse_args([bad_ver])
                self.assertEqual(ctx.exception.code, 2)

        for bad_date in ("2027-02-30", "2027/01/01", "01-01-2027", "not-a-date"):
            with self.subTest(date=bad_date):
                with patch("sys.stderr", io.StringIO()), self.assertRaises(SystemExit) as ctx:
                    bump_version.parse_args(["0.5.5", "--date", bad_date])
                self.assertEqual(ctx.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
